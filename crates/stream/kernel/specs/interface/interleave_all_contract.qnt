// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receiver of `interleaveAll` see, with two other sources and with none.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3450-3483, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:440-541, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:95-130, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:28-125
// Differences: none.
//
// Every step runs until the graph rests. With other sources, a detacher stands in front of each input: it
// asks at once and holds one element until the input has its turn. An input whose sender has finished stays
// open until this element is gone. Without other sources there is no stage at all, and no detacher.
module interleave_all_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3474
  pure val NO_LINE: Line = { sender: Absent, held: false, asked: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:126
  pure val NEW_LINE: Line = { sender: Sending, held: false, asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3471
  type Input = First | Second | Third

  // fraktor-added: the input whose element the receiver got last.
  type From = Nowhere | FromFirst | FromSecond | FromThird

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  type Sender = Absent | Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:465-467
  type Receiver = Receiving | Completed | Failed | Left | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:95-130
  type Line = { sender: Sender, held: bool, asked: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:482-538
  type State = {
    // fraktor-added: what a replay compares, without the elements that the detachers hold.
    got: int, last: From, end: Receiver, first: Line, second: Line, third: Line,
    // The arguments, the demand of the receiver, and the counter and the index of the stage.
    joined: bool, segment: int, eager: bool, demand: bool, count: int, current: Input,
    // fraktor-added: the input that gave last, how many elements it gave in a row, and whether an element
    // ever came out of turn.
    giver: Input, streak: int, outOfTurn: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ joined: bool, segment: int, eager: bool })
    | Ask
    | Leave
    | SenderGives({ input: Input })
    | SenderCompletes({ input: Input })
    | SenderFails({ input: Input })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:476
  pure def isRefused(joined: bool, segment: int): bool = joined and segment == 0

  // The giver before the first element is the last input, so that the first one is next.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3474-3481
  pure def initial(joined: bool, segment: int, eager: bool): State = {
    val refused = isRefused(joined, segment)
    val other = if (joined and not(refused)) NEW_LINE else NO_LINE
    {
      got: 0, last: Nowhere, end: if (refused) Refused else Receiving,
      first: if (refused) NO_LINE else { ...NEW_LINE, asked: joined }, second: other, third: other,
      joined: joined, segment: segment, eager: eager, demand: false, count: 0, current: First,
      giver: Third, streak: segment, outOfTurn: false,
    }
  }

  // fraktor-added: the line of an input.
  pure def lineOf(s: State, input: Input): Line = match input {
    | First => s.first
    | Second => s.second
    | Third => s.third
  }

  // fraktor-added: replaces the line of an input.
  pure def withLine(s: State, input: Input, line: Line): State = match input {
    | First => { ...s, first: line }
    | Second => { ...s, second: line }
    | Third => { ...s, third: line }
  }

  // fraktor-added: names the input to the receiver.
  pure def fromOf(input: Input): From = match input {
    | First => FromFirst
    | Second => FromSecond
    | Third => FromThird
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:111-113
  pure def isOpen(line: Line): bool = line.sender == Sending or line.held

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:493-496
  pure def following(input: Input): Input = match input {
    | First => Second
    | Second => Third
    | Third => First
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:490-508
  pure def nextOpen(s: State, input: Input): Input = {
    val near = following(input)
    val far = following(near)
    if (isOpen(lineOf(s, near))) near
    else if (isOpen(lineOf(s, far))) far
    else input
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:506-507
  pure def switched(s: State): State = { ...s, count: 0, current: nextOpen(s, s.current) }

  // An input gives up to `segment` elements in a row while another one is open, and then the next open one
  // follows. This looks only at what has come out, and not at the counter and the index of the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3452-3453
  pure def inTurn(s: State, input: Input): bool = {
    val near = following(s.giver)
    val far = following(near)
    val nearOpen = isOpen(lineOf(s, near))
    if (input == s.giver) s.streak < s.segment or not(nearOpen or isOpen(lineOf(s, far)))
    else and {
      s.streak == s.segment or not(isOpen(lineOf(s, s.giver))),
      input == near or not(nearOpen),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def dismissed(line: Line): Line =
    { ...line, held: false, sender: if (line.sender == Sending) Cancelled else line.sender }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def inputsCancelled(s: State): State =
    { ...s, demand: false, first: dismissed(s.first), second: dismissed(s.second), third: dismissed(s.third) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:487
  pure def allClosed(s: State): bool = not(isOpen(s.first)) and not(isOpen(s.second)) and not(isOpen(s.third))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:520-530
  pure def inputClosed(s: State, input: Input): State =
    if (s.eager or allClosed(s)) { ...inputsCancelled(s), end: Completed }
    else if (input == s.current) switched(s)
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:514-518
  pure def pushed(s: State): State = {
    val input = s.current
    val line = lineOf(s, input)
    val sent = {
      ...withLine(s, input, { ...line, held: false }),
      got: s.got + 1, last: fromOf(input), demand: false, count: s.count + 1,
      giver: input, streak: if (input == s.giver) s.streak + 1 else 1,
      outOfTurn: s.outOfTurn or not(inTurn(s, input)),
    }
    val turned = if (sent.count == s.segment) switched(sent) else sent
    if (line.sender == Finished) inputClosed(turned, input) else turned
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:534-535
  pure def served(s: State): State = if (s.demand and lineOf(s, s.current).held) pushed(s) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:115-122
  pure def isWanted(s: State, line: Line): bool =
    line.sender == Sending and not(line.held) and (s.joined or s.demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:102-127
  pure def asking(s: State): State = {
    ...s,
    first: { ...s.first, asked: isWanted(s, s.first) },
    second: { ...s.second, asked: isWanted(s, s.second) },
    third: { ...s.third, asked: isWanted(s, s.third) },
  }

  // The steps name every state in between: Apalache copies an argument to each place that reads it, but
  // evaluates a `val` once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:534-535
  pure def afterAsk(s: State): State = {
    val pulled = { ...s, demand: true }
    val settled = if (s.joined) served(pulled) else pulled
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:102-109
  pure def afterElement(s: State, input: Input): State = {
    val settled =
      if (s.joined) {
        val taken = withLine(s, input, { ...lineOf(s, input), held: true })
        served(taken)
      } else { ...s, got: s.got + 1, last: fromOf(input), demand: false }
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:111-113
  pure def afterCompletion(s: State, input: Input): State = {
    val line = { ...lineOf(s, input), sender: Finished }
    val finished = withLine(s, input, line)
    val closed = if (line.held) finished else inputClosed(finished, input)
    val settled = served(closed)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3459
  pure def afterFailure(s: State, input: Input): State = {
    val broken = withLine(s, input, { ...lineOf(s, input), sender: Broke })
    val settled = { ...inputsCancelled(broken), end: Failed }
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3468
  pure def afterLeaving(s: State): State = {
    val settled = { ...inputsCancelled(s), end: Left }
    asking(settled)
  }

  // fraktor-added: some input has a sender that ended like this.
  pure def someSender(s: State, sender: Sender): bool =
    s.first.sender == sender or s.second.sender == sender or s.third.sender == sender

  // fraktor-added: the sender of the input has finished and its last element is gone.
  pure def isUsedUp(line: Line): bool = line.sender == Finished and not(line.held)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3470-3473
  action begin(joined: bool, segment: int, eager: bool): bool = all {
    state' = initial(joined, segment, eager),
    lastAction' = Begin({ joined: joined, segment: segment, eager: eager }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3470-3473
  action init: bool = {
    nondet joined = Set(true, false).oneOf()
    nondet segment = Set(0, 1, 2).oneOf()
    nondet eager = Set(true, false).oneOf()
    begin(joined, segment, eager)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:534-535
  action ask: bool = all {
    state.end == Receiving, not(state.demand),
    state' = afterAsk(state), lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3468
  action leave: bool = all {
    state.end == Receiving,
    state' = afterLeaving(state), lastAction' = Leave,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:102-109
  action senderGives(input: Input): bool = all {
    lineOf(state, input).asked,
    state' = afterElement(state, input), lastAction' = SenderGives({ input: input }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:111-113
  action senderCompletes(input: Input): bool = all {
    lineOf(state, input).sender == Sending,
    state' = afterCompletion(state, input), lastAction' = SenderCompletes({ input: input }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3459
  action senderFails(input: Input): bool = all {
    lineOf(state, input).sender == Sending,
    state' = afterFailure(state, input), lastAction' = SenderFails({ input: input }),
  }

  // fraktor-added: one of the senders acts.
  action senderActs: bool = {
    nondet input = Set(First, Second, Third).oneOf()
    any { senderGives(input), senderCompletes(input), senderFails(input) }
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.end != Receiving, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, leave, senderActs, idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3452-3453
  val turnsAreKept: bool = not(state.outOfTurn)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:490-508
  val theCurrentInputIsOpen: bool = state.end == Receiving implies isOpen(lineOf(state, state.current))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:534-535
  val aDemandIsServedAtOnce: bool = state.demand implies not(lineOf(state, state.current).held)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:95-130
  val everyJoinedInputIsAskedAhead: bool = (state.joined and state.end == Receiving) implies and {
    state.first.asked == (state.first.sender == Sending and not(state.first.held)),
    state.second.asked == (state.second.sender == Sending and not(state.second.held)),
    state.third.asked == (state.third.sender == Sending and not(state.third.held)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3474
  val aLoneSourceIsAskedOnDemand: bool = not(state.joined) implies and {
    state.first.asked == (state.demand and state.first.sender == Sending),
    not(state.first.held), state.second == NO_LINE, state.third == NO_LINE,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:476
  val onlyAZeroSegmentIsRefused: bool = (state.end == Refused) == (state.joined and state.segment == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3455-3466
  val completesWithItsInputs: bool = state.end.in(Set(Receiving, Completed)) implies
    (state.end == Completed) == (
      if (state.joined and not(state.eager)) and {
        isUsedUp(state.first), isUsedUp(state.second), isUsedUp(state.third),
      } else or {
        isUsedUp(state.first), isUsedUp(state.second), isUsedUp(state.third),
      })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3459
  val aFailureEndsTheStream: bool = someSender(state, Broke) == (state.end == Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3468
  val anEndedStreamHasNoSender: bool = state.end != Receiving implies not(someSender(state, Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3470-3483
  val invariant: bool = and {
    turnsAreKept,
    theCurrentInputIsOpen,
    aDemandIsServedAtOnce,
    everyJoinedInputIsAskedAhead,
    aLoneSourceIsAskedOnDemand,
    onlyAZeroSegmentIsRefused,
    completesWithItsInputs,
    aFailureEndsTheStream,
    anEndedStreamHasNoSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:30-36
  run aSegmentEndsATurnTest = begin(true, 2, false)
    .then(senderGives(Third)).then(senderGives(Second)).then(senderGives(First))
    .expect(state.got == 0 and state.first.held and not(state.first.asked) and invariant)
    .then(ask).expect(state.last == FromFirst and state.first.asked and invariant)
    .then(ask).then(senderGives(First)).expect(state.last == FromFirst and state.got == 2 and invariant)
    .then(ask).expect(state.last == FromSecond and state.got == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:30-36
  run turnsGoRoundTest = begin(true, 2, false)
    .then(senderGives(Third)).then(senderGives(Second)).then(senderGives(First))
    .expect(state.got == 0 and state.first.held and not(state.first.asked) and invariant)
    .then(ask).expect(state.last == FromFirst and state.first.asked and invariant)
    .then(ask).then(senderGives(First)).expect(state.last == FromFirst and state.got == 2 and invariant)
    .then(ask).expect(state.last == FromSecond and invariant)
    .then(ask).then(senderGives(First)).expect(state.got == 3 and state.first.held and invariant)
    .then(senderGives(Second)).expect(state.last == FromSecond and state.got == 4 and invariant)
    .then(ask).expect(state.last == FromThird and invariant)
    .then(ask).then(senderGives(Third)).expect(state.last == FromThird and invariant)
    .then(ask).expect(state.last == FromFirst and state.got == 7 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:520-527
  run aFinishedInputGivesItsTurnOnTest = begin(true, 2, false)
    .then(senderGives(Second)).then(senderGives(First)).then(ask).then(ask)
    .then(senderCompletes(First)).expect(state.last == FromSecond and state.got == 2 and invariant)

  // The first input has given one element of its segment when it finishes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:506
  run theNextInputHasAWholeSegmentTest = begin(true, 2, false)
    .then(senderGives(Second)).then(senderGives(First)).then(senderCompletes(First)).then(ask).then(ask)
    .expect(state.last == FromSecond and state.got == 2 and invariant)
    .then(senderGives(Third)).then(ask).expect(state.got == 2 and state.third.held and invariant)
    .then(senderGives(Second)).expect(state.last == FromSecond and state.got == 3 and invariant)
    .then(ask).expect(state.last == FromThird and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:44-49
  run emptyOthersAreSkippedTest = begin(true, 1, false)
    .then(senderCompletes(Second)).then(senderCompletes(Third))
    .then(ask).then(senderGives(First)).then(ask).then(senderGives(First))
    .expect(state.last == FromFirst and state.got == 2 and invariant)
    .then(senderGives(First)).then(senderCompletes(First))
    .expect(state.end == Receiving and state.first.held and invariant)
    .then(ask).expect(state.end == Completed and state.got == 3 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:520-530
  run completesWithTheLastInputTest = begin(true, 1, false)
    .then(senderCompletes(First)).then(senderCompletes(Third))
    .expect(state.end == Receiving and state.second.asked and invariant)
    .then(senderCompletes(Second)).expect(state.end == Completed and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:51-57
  run eagerCloseWithTheFirstTest = begin(true, 2, true)
    .then(senderGives(First)).then(senderGives(Second)).then(senderCompletes(First))
    .expect(state.end == Receiving and invariant)
    .then(ask)
    .expect(state.end == Completed and state.last == FromFirst and state.second.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:59-94
  run eagerCloseWithAnotherTest = begin(true, 2, true)
    .then(ask).then(senderGives(First)).then(senderGives(Second)).then(senderGives(Third))
    .then(ask).then(senderGives(First)).then(ask).expect(state.last == FromSecond and invariant)
    .then(senderGives(Second)).then(senderCompletes(Second)).expect(state.end == Receiving and invariant)
    .then(ask).expect(state.end == Completed and state.got == 4 and state.third.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:520-530
  run eagerCloseWithoutATurnTest = begin(true, 2, true)
    .then(ask).then(senderCompletes(Third))
    .expect(state.end == Completed and state.first.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:38-42
  run aLoneSourcePassesTest = begin(false, 2, false)
    .expect(not(state.first.asked) and invariant)
    .then(ask).expect(state.first.asked and invariant)
    .then(senderGives(First)).expect(state.got == 1 and not(state.first.asked) and invariant)
    .then(ask).then(senderGives(First)).then(ask).then(senderGives(First))
    .then(senderCompletes(First)).expect(state.end == Completed and state.got == 3 and invariant)

  // Nothing looks at the length of the segment without other sources.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3474
  run aLoneSourceIgnoresTheSegmentTest = begin(false, 0, true)
    .then(ask).then(senderGives(First)).expect(state.got == 1 and invariant)
    .then(leave).expect(state.first.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:476
  run aZeroSegmentIsRefusedTest = begin(true, 0, false)
    .expect(state.end == Refused and invariant).then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3459
  run aFailureDropsTheElementsTest = begin(true, 2, false)
    .then(senderGives(First)).then(senderGives(Third)).then(senderFails(Third))
    .expect(state.end == Failed and state.got == 0 and state.first.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala:96-110
  run leavingCancelsTheInputsTest = begin(true, 2, false)
    .then(leave).expect(state.end == Left and state.first.sender == Cancelled and
      state.second.sender == Cancelled and state.third.sender == Cancelled and invariant)
}
