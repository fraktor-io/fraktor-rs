// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `log(name, extract)` of a flow with context writes, and what its neighbours see. The operator logs
// each element without its context, or what `extract` makes of the element, and passes the pair on as it
// is. The levels are those of the attributes of the flow, and the logger is that of the materializer
// unless the user gives one.
//
// `extract` fails for the element BAD, under each directive of the supervision strategy.
// `stream_log_contract` states the records of the other ends of the stream.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:453-457, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:170-171, stream/src/main/scala/org/apache/pekko/stream/scaladsl/SourceWithContext.scala:141-142, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1640-1752
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:42-117
// Differences: none.
module with_context_log_contract {
  // fraktor-added: `extract` fails for this element.
  pure val BAD = 9

  // fraktor-added: `extract` makes this many times the element of it.
  pure val FACTOR = 100

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // The default, or what `withAttributes(logLevels(...))` sets.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:64-67
  type Levels = Default | ElementsOff | Raised

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:447-448
  type Level = Off | Debug | Info | Warning

  // `log(name)` and `log(name, extract)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:453
  type Extraction = Whole | Extracted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1657-1663
  type Logger = OfTheMaterializer | OfTheUser

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:50-52
  type Event = Element(int) | UpstreamFinished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:50-52
  type Record = { level: Level, logger: Logger, event: Event }

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1673-1678
  type Receiver = Receiving | GotCompletion | GotCallbackFailure

  // fraktor-added: an element that the receiver got, and its context, the number of the element given.
  type Pair = { element: int, context: int }

  // fraktor-added: the arguments and the attributes of one `log`.
  type Settings = { levels: Levels, extraction: Extraction, logger: Logger, strategy: Strategy }

  // fraktor-added: one record for the operator, its two neighbours and the log.
  type State = {
    settings: Settings,
    given: List[int],
    asked: bool,
    got: List[Pair],
    records: List[Record],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start(Settings)
    | ReceiverAsks
    | SenderGives({ element: int })
    | SenderCompletes
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a stream that has just started.
  pure def initialOf(settings: Settings): State = {
    settings: settings,
    given: [],
    asked: false,
    got: [],
    records: [],
    sender: Sending,
    receiver: Receiving,
  }

  // `DefaultLogLevels`, and the levels of the attributes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1749-1750
  pure def elementLevel(levels: Levels): Level = match levels {
    | Default => Debug
    | ElementsOff => Off
    | Raised => Info
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1749-1750
  pure def finishLevel(levels: Levels): Level = match levels {
    | Default => Debug
    | ElementsOff => Debug
    | Raised => Warning
  }

  // `extract` gets the element alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:455
  pure def extracted(extraction: Extraction, element: int): int =
    if (extraction == Whole) element else element * FACTOR

  // `extract` runs only when the elements are logged.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1668-1669
  pure def extractFails(settings: Settings, element: int): bool =
    settings.extraction == Extracted and elementLevel(settings.levels) != Off and element == BAD

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State =
    { ...s, asked: false, sender: if (s.sender == Sending) Cancelled else s.sender, receiver: how }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1668-1669
  pure def recorded(s: State, level: Level, event: Event): State =
    if (level == Off) s
    else { ...s, records: s.records.append({ level: level, logger: s.settings.logger, event: event }) }

  // fraktor-added: `push(out, (element, context))`; the context is that of the last element given.
  pure def emitted(s: State, element: int): State =
    { ...s, got: s.got.append({ element: element, context: s.given.length() }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1672-1678
  pure def failed(s: State): State = match s.settings.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, asked: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1665-1679
  pure def logged(before: State, element: int): State = {
    val s = { ...before, asked: false, given: before.given.append(element) }
    if (extractFails(s.settings, element)) failed(s)
    else emitted(
      recorded(s, elementLevel(s.settings.levels), Element(extracted(s.settings.extraction, element))), element)
  }

  // fraktor-added: starts the stream of one `log`.
  action start(settings: Settings): bool = all {
    state' = initialOf(settings),
    lastAction' = Start(settings),
  }

  // fraktor-added: every combination of the settings.
  action init: bool = {
    nondet levels = Set(Default, ElementsOff, Raised).oneOf()
    nondet extraction = Set(Whole, Extracted).oneOf()
    nondet logger = Set(OfTheMaterializer, OfTheUser).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start({ levels: levels, extraction: extraction, logger: logger, strategy: strategy })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1681
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.asked),
    state' = { ...state, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1665-1679
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = logged(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1699-1704
  action senderCompletes: bool = all {
    state.sender == Sending,
    val s = { ...state, sender: Completed }
    state' = ended(recorded(s, finishLevel(s.settings.levels), UpstreamFinished), GotCompletion),
    lastAction' = SenderCompletes,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2, BAD).oneOf()
    any { receiverAsks, senderGives(element), senderCompletes, idle }
  }

  // The log changes neither an element nor its context, and only a failed `extract` drops a pair.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:453-457
  val pairsPassUnchanged: bool =
    state.got == state.given.foldl({ count: 0, pairs: [] }, (seen, element) => {
      count: seen.count + 1,
      pairs: if (extractFails(state.settings, element)) seen.pairs
        else seen.pairs.append({ element: element, context: seen.count + 1 }),
    }).pairs

  // The elements of the log are those that passed, in their order and without their contexts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:50-52
  val elementsAreLoggedWithoutContext: bool = {
    val texts = state.records.foldl([], (seen, record) => match record.event {
      | Element(text) => seen.append(text)
      | UpstreamFinished => seen
    })
    texts == (if (elementLevel(state.settings.levels) == Off) []
      else state.got.foldl([], (seen, pair) => seen.append(extracted(state.settings.extraction, pair.element))))
  }

  // The completion is the last record, and only the completion of the sender writes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1699-1704
  val completionIsLoggedLast: bool = {
    val finished = state.records.indices().filter(i => state.records[i].event == UpstreamFinished)
    finished == (if (state.sender == Completed) Set(state.records.length() - 1) else Set())
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1655-1669
  val recordsFollowTheSettings: bool = state.records.indices().forall(i => {
    val record = state.records[i]
    val level = if (record.event == UpstreamFinished) finishLevel(state.settings.levels)
      else elementLevel(state.settings.levels)
    record.level == level and record.logger == state.settings.logger
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1672-1678
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff (state.settings.strategy == Stop and
    state.given.indices().exists(i => extractFails(state.settings, state.given[i])))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1665-1704
  val invariant: bool = and {
    pairsPassUnchanged,
    elementsAreLoggedWithoutContext,
    completionIsLoggedLast,
    recordsFollowTheSettings,
    onlyStopFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:42-53
  run everyElementIsLoggedTest =
    start({ levels: Default, extraction: Whole, logger: OfTheMaterializer, strategy: Stop })
      .then(receiverAsks).then(senderGives(2)).then(receiverAsks).then(senderGives(1)).then(senderCompletes)
      .expect(state.records.length() == 3 and state.records[0].event == Element(2) and invariant)
      .then(idle).expect(state.records.length() == 3 and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:55-61
  run extractedValueIsLoggedTest =
    start({ levels: Default, extraction: Extracted, logger: OfTheMaterializer, strategy: Stop })
      .then(receiverAsks).then(senderGives(1)).then(senderCompletes)
      .expect(state.records[0].event == Element(100) and state.got == [{ element: 1, context: 1 }] and invariant)

  // Without a log of the elements `extract` does not run, so it does not fail either.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala:63-75
  run elementLoggingCanBeOffTest =
    start({ levels: ElementsOff, extraction: Extracted, logger: OfTheMaterializer, strategy: Stop })
      .then(receiverAsks).then(senderGives(BAD)).then(receiverAsks).then(senderCompletes)
      .expect(state.records == [{ level: Debug, logger: OfTheMaterializer, event: UpstreamFinished }] and invariant)
      .expect(state.got == [{ element: BAD, context: 1 }])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1655-1663
  run attributesAndLoggerOfTheUserTest =
    start({ levels: Raised, extraction: Whole, logger: OfTheUser, strategy: Stop })
      .then(receiverAsks).then(senderGives(1)).then(senderCompletes)
      .expect(state.records[0] == { level: Info, logger: OfTheUser, event: Element(1) } and invariant)
      .expect(state.records[1] == { level: Warning, logger: OfTheUser, event: UpstreamFinished })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1672-1675
  run stopFailsTheStreamTest =
    start({ levels: Default, extraction: Extracted, logger: OfTheMaterializer, strategy: Stop })
      .then(receiverAsks).then(senderGives(BAD))
      .expect(state.receiver == GotCallbackFailure and state.records == [] and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1676
  run resumeSkipsTheFailedElementTest =
    start({ levels: Default, extraction: Extracted, logger: OfTheUser, strategy: Resume })
      .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and state.records == [] and invariant)
      .then(senderGives(2)).expect(state.got == [{ element: 2, context: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1676
  run restartSkipsTheFailedElementTest =
    start({ levels: Raised, extraction: Extracted, logger: OfTheMaterializer, strategy: Restart })
      .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and state.records == [] and invariant)
      .then(senderGives(1)).expect(state.records[0].event == Element(100) and invariant)
}
