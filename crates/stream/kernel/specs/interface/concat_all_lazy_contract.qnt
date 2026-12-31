// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receiver of a stream with `concatAllLazy` see, for up to two later sources.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3695-3763, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3768-3781, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1411-1458, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:435-443, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:957-978, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935, stream/src/main/scala/org/apache/pekko/stream/impl/SingleConcat.scala:34-56, stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:37-108, stream/src/main/scala/org/apache/pekko/stream/impl/FailedConcat.scala:34-60
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:34-108, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala:240-501
// Differences: none.
//
// Every step runs until the graph rests. All sources start together with the stream. A later one is only
// not asked before its turn, so it sees at once that the stream is over.
//
// A source whose elements are known already has no sender. The stream gives its elements when its turn comes.
module concat_all_lazy_contract {
  // The three branches of `internalConcatAll`, and the sources that `internalConcat` does not run: the empty
  // one, one element, two elements, and a failure. The `Breaking` ones have three elements, whose second one
  // cannot be made, and the supervision strategy in their name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3721-3781
  type Later =
    | Nothing | OnlyEmpty | OnlySingle | OnlyIterable | OnlyFailed
    | BreakingStop | BreakingResume | BreakingRestart
    | One | Two

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1418
  type Port = First | Second | Third

  // fraktor-added: the source whose element the receiver got last.
  type From = Nowhere | FromFirst | FromSecond | FromThird

  // fraktor-added: `Absent` stands for a source that the stream does not have.
  type Sender = Absent | Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3710-3716
  type Receiver = Receiving | Completed | Failed | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:96-102
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1423-1455
  type State = {
    // fraktor-added: what a replay compares.
    got: int, last: From, end: Receiver,
    firstSender: Sender, secondSender: Sender, thirdSender: Sender,
    firstAsked: bool, secondAsked: bool, thirdAsked: bool,
    // The stage: the input whose turn it is, and the demand of the receiver.
    active: Port, demand: bool,
    // The elements that the stage itself still has for the turn of the second source, the one of them (counted
    // from the end) that breaks, what follows then, and whether the stage has failed by itself.
    kept: int, breaksAt: int, strategy: Strategy, broken: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ later: Later })
    | Ask
    | Leave
    | SenderGives({ port: Port })
    | SenderGivesTheLast({ port: Port })
    | SenderCompletes({ port: Port })
    | SenderFails({ port: Port })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3773-3780
  pure def wired(later: Later): State = {
    got: 0, last: Nowhere, end: Receiving,
    firstSender: Sending,
    secondSender: if (later == One or later == Two) Sending else Absent,
    thirdSender: if (later == Two) Sending else Absent,
    firstAsked: false, secondAsked: false, thirdAsked: false,
    active: First, demand: false,
    kept: match later {
      | OnlySingle => 1
      | OnlyIterable => 2
      | BreakingStop => 3
      | BreakingResume => 3
      | BreakingRestart => 3
      | _ => 0
    },
    breaksAt: if (later.in(Set(BreakingStop, BreakingResume, BreakingRestart))) 2 else 0,
    strategy: if (later == BreakingResume) Resume else if (later == BreakingRestart) Restart else Stop,
    broken: later == OnlyFailed,
  }

  // fraktor-added: the sender of an input.
  pure def senderOf(s: State, port: Port): Sender = match port {
    | First => s.firstSender
    | Second => s.secondSender
    | Third => s.thirdSender
  }

  // fraktor-added: whether the stage has asked an input for an element.
  pure def isAsked(s: State, port: Port): bool = match port {
    | First => s.firstAsked
    | Second => s.secondAsked
    | Third => s.thirdAsked
  }

  // fraktor-added: the sender of an input has ended.
  pure def withSender(s: State, port: Port, sender: Sender): State = match port {
    | First => { ...s, firstSender: sender }
    | Second => { ...s, secondSender: sender }
    | Third => { ...s, thirdSender: sender }
  }

  // fraktor-added: names a source by its input.
  pure def from(port: Port): From = match port {
    | First => FromFirst
    | Second => FromSecond
    | Third => FromThird
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1453
  pure def asking(s: State): State = {
    ...s,
    firstAsked: s.demand and s.active == First,
    secondAsked: s.demand and s.active == Second,
    thirdAsked: s.demand and s.active == Third,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1435-1437
  pure def pushed(s: State, port: Port): State = { ...s, demand: false, got: s.got + 1, last: from(port) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def dismissed(sender: Sender): Sender = if (sender == Sending) Cancelled else sender

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:957-978
  pure def ended(s: State, end: Receiver): State = {
    ...s, demand: false, end: end,
    firstSender: dismissed(s.firstSender),
    secondSender: dismissed(s.secondSender),
    thirdSender: dismissed(s.thirdSender),
  }

  // A failure that is known already ends the stream when it starts, whatever the first source does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FailedConcat.scala:43-49
  pure def initial(later: Later): State = {
    val fresh = wired(later)
    if (fresh.broken) ended(fresh, Failed) else fresh
  }

  // The turn goes to the next source that has not finished yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1447
  pure def turnPassed(s: State): State =
    if (s.active == First and (s.secondSender == Sending or s.kept > 0)) { ...s, active: Second }
    else if (s.active != Third and s.thirdSender == Sending) { ...s, active: Third }
    else ended(s, Completed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1447
  pure def finished(s: State, port: Port): State = {
    val closed = withSender(s, port, Finished)
    if (port == s.active) turnPassed(closed) else closed
  }

  // The stage gives the first of its last `left` elements, and completes with the last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:70-77
  pure def given(s: State, left: int): State = {
    val sent = { ...pushed(s, Second), kept: left - 1 }
    if (sent.kept == 0) ended(sent, Completed) else sent
  }

  // The stage serves a demand as soon as it is its turn. `Resume` goes on behind the element that breaks, and
  // `Restart` begins again with all three.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:58-102
  pure def served(s: State): State =
    if (not(s.demand) or s.active != Second or s.kept == 0) s
    else if (s.kept != s.breaksAt) given(s, s.kept)
    else match s.strategy {
      | Stop => ended({ ...s, broken: true }, Failed)
      | Resume => given(s, s.kept - 1)
      | Restart => given(s, 3)
    }

  // fraktor-added: the stage serves the demand by itself, or asks the source whose turn it is.
  pure def rested(s: State): State = {
    val settled = served(s)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1453
  pure def afterAsk(s: State): State = rested({ ...s, demand: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1435-1437
  pure def afterElement(s: State, port: Port): State = {
    val sent = pushed(s, port)
    asking(sent)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1435-1447
  pure def afterLastElement(s: State, port: Port): State = {
    val sent = pushed(s, port)
    val settled = finished(sent, port)
    rested(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1447
  pure def afterCompletion(s: State, port: Port): State = {
    val settled = finished(s, port)
    rested(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:68-80
  pure def afterFailure(s: State, port: Port): State = {
    val broken = withSender(s, port, Broke)
    val settled = ended(broken, Failed)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:54-66
  pure def afterLeaving(s: State): State = {
    val settled = ended(s, Left)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3718-3719
  action begin(later: Later): bool = all { state' = initial(later), lastAction' = Begin({ later: later }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3718-3719
  action init: bool = {
    nondet later = Set(
      Nothing, OnlyEmpty, OnlySingle, OnlyIterable, OnlyFailed, BreakingStop, BreakingResume, BreakingRestart, One, Two,
    ).oneOf()
    begin(later)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1453
  action ask: bool = all {
    state.end == Receiving, not(state.demand),
    state' = afterAsk(state), lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:54-66
  action leave: bool = all {
    state.end == Receiving,
    state' = afterLeaving(state), lastAction' = Leave,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1435-1437
  action senderGives(port: Port): bool = all {
    isAsked(state, port),
    state' = afterElement(state, port), lastAction' = SenderGives({ port: port }),
  }

  // A source of elements, such as `Source(1 to 2)`, completes together with its last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:34-46
  action senderGivesTheLast(port: Port): bool = all {
    isAsked(state, port),
    state' = afterLastElement(state, port), lastAction' = SenderGivesTheLast({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1439-1447
  action senderCompletes(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterCompletion(state, port), lastAction' = SenderCompletes({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:68-80
  action senderFails(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterFailure(state, port), lastAction' = SenderFails({ port: port }),
  }

  // fraktor-added: one of the senders acts.
  action senderActs: bool = {
    nondet port = Set(First, Second, Third).oneOf()
    any { senderGives(port), senderGivesTheLast(port), senderCompletes(port), senderFails(port) }
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.end != Receiving, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, leave, senderActs, idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3704
  val onlyTheActiveIsAsked: bool = and {
    state.firstAsked implies state.active == First,
    state.secondAsked implies state.active == Second,
    state.thirdAsked implies state.active == Third,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3712
  val aDemandReachesTheActive: bool = isAsked(state, state.active) == state.demand

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3695-3698
  val theOrderIsKept: bool = and {
    state.active != First implies state.firstSender == Finished,
    state.active == Third implies state.secondSender == Finished,
    state.last == FromSecond implies state.firstSender == Finished,
    state.last == FromThird implies state.firstSender == Finished and state.secondSender == Finished,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1442-1443
  val theActiveStillSends: bool =
    state.end == Receiving implies
    (senderOf(state, state.active) == Sending or (state.active == Second and state.kept > 0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3714
  val completesWithTheLast: bool =
    (state.end == Completed) ==
    (state.kept == 0 and
     Set(state.firstSender, state.secondSender, state.thirdSender).forall(sender => sender.in(Set(Finished, Absent))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3708
  val aFailureEndsTheStream: bool =
    (state.broken or Set(state.firstSender, state.secondSender, state.thirdSender).contains(Broke)) ==
    (state.end == Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:54-66
  val anEndedStreamHasNoSender: bool =
    state.end != Receiving implies
    not(Set(state.firstSender, state.secondSender, state.thirdSender).contains(Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3700-3702
  val everySourceRunsFromTheStart: bool =
    state.end == Receiving implies
    not(Set(state.firstSender, state.secondSender, state.thirdSender).contains(Cancelled))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3695-3719
  val invariant: bool = and {
    onlyTheActiveIsAsked,
    aDemandReachesTheActive,
    theOrderIsKept,
    theActiveStillSends,
    completesWithTheLast,
    aFailureEndsTheStream,
    anEndedStreamHasNoSender,
    everySourceRunsFromTheStart,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:34-46
  run allSourcesInOrderTest = begin(Two)
    .expect(not(state.firstAsked) and not(state.secondAsked) and not(state.thirdAsked) and invariant)
    .then(ask).expect(state.firstAsked and not(state.secondAsked) and not(state.thirdAsked) and invariant)
    .then(senderGives(First)).then(ask).then(senderGivesTheLast(First))
    .expect(state.got == 2 and state.last == FromFirst and state.active == Second and not(state.secondAsked) and invariant)
    .then(ask).then(senderGivesTheLast(Second)).expect(state.last == FromSecond and invariant)
    .then(ask).then(senderGives(Third)).expect(state.last == FromThird and state.end == Receiving and invariant)
    .then(senderCompletes(Third)).expect(state.end == Completed and state.got == 4 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1445
  run aWaitingDemandGoesToTheNextTest = begin(Two)
    .then(ask).then(senderCompletes(First)).expect(state.secondAsked and not(state.firstAsked) and invariant)
    .then(senderCompletes(Second)).expect(state.thirdAsked and not(state.secondAsked) and invariant)
    .then(senderGivesTheLast(Third)).expect(state.end == Completed and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1442-1443
  run aFinishedSourceIsSkippedTest = begin(Two)
    .then(senderCompletes(Second)).expect(state.active == First and state.end == Receiving and invariant)
    .then(ask).then(senderCompletes(First)).expect(state.thirdAsked and invariant)
    .then(senderGivesTheLast(Third)).expect(state.last == FromThird and state.end == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1442-1443
  run finishedLaterSourcesEndWithTheFirstTest = begin(Two)
    .then(senderCompletes(Third)).then(senderCompletes(Second)).then(ask)
    .then(senderGivesTheLast(First)).expect(state.end == Completed and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3771
  run oneLaterSourceTest = begin(One)
    .then(ask).then(senderGivesTheLast(First)).expect(state.end == Receiving and not(state.secondAsked) and invariant)
    .then(ask).then(senderGivesTheLast(Second)).expect(state.end == Completed and state.last == FromSecond and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:48-52
  run noLaterSourceTest = begin(Nothing)
    .then(ask).then(senderGives(First)).then(ask).then(senderGivesTheLast(First))
    .expect(state.end == Completed and state.got == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SingleConcat.scala:49-51
  run aSingleElementWaitsForADemandTest = begin(OnlySingle)
    .then(ask).then(senderGives(First)).then(senderCompletes(First))
    .expect(state.end == Receiving and state.got == 1 and state.active == Second and invariant)
    .then(ask).expect(state.end == Completed and state.got == 2 and state.last == FromSecond and invariant)

  // The demand that the first source has left goes to the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SingleConcat.scala:49-51
  run aWaitingDemandTakesTheSingleElementTest = begin(OnlySingle)
    .then(ask).then(senderCompletes(First))
    .expect(state.end == Completed and state.got == 1 and state.last == FromSecond and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:58-77
  run anIterableCompletesWithItsLastElementTest = begin(OnlyIterable)
    .then(ask).then(senderGivesTheLast(First)).expect(state.end == Receiving and state.got == 1 and invariant)
    .then(ask).expect(state.end == Receiving and state.got == 2 and state.last == FromSecond and invariant)
    .then(ask).expect(state.end == Completed and state.got == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:62-65
  run aWaitingDemandTakesOneOfTheIterableTest = begin(OnlyIterable)
    .then(ask).then(senderCompletes(First)).expect(state.end == Receiving and state.got == 1 and invariant)
    .then(leave).expect(state.end == Left and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala:492-501
  run stopFailsTheStreamAtABrokenElementTest = begin(BreakingStop)
    .then(ask).then(senderCompletes(First)).expect(state.end == Receiving and state.got == 1 and invariant)
    .then(ask).expect(state.end == Failed and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala:461-473
  run resumeLeavesABrokenElementOutTest = begin(BreakingResume)
    .then(ask).then(senderCompletes(First)).expect(state.end == Receiving and state.got == 1 and invariant)
    .then(ask).expect(state.end == Completed and state.got == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala:475-490
  run restartBeginsAgainAtABrokenElementTest = begin(BreakingRestart)
    .then(ask).then(senderCompletes(First)).expect(state.end == Receiving and state.got == 1 and invariant)
    .then(ask).expect(state.end == Receiving and state.got == 2 and invariant)
    .then(ask).expect(state.end == Receiving and state.got == 3 and invariant)
    .then(leave).expect(state.end == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala:435-444
  run aKnownFailureDoesNotWaitTest = begin(OnlyFailed)
    .expect(state.end == Failed and state.got == 0 and state.firstSender == Cancelled and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run aFailureOfTheFirstKeepsTheElementsBackTest = begin(OnlyIterable)
    .then(ask).then(senderFails(First)).expect(state.end == Failed and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3723
  run anEmptyLaterSourceTest = begin(OnlyEmpty)
    .then(ask).then(senderGivesTheLast(First)).expect(state.end == Completed and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:54-66
  run leavingCancelsTheLaterSourcesTest = begin(Two)
    .then(ask).then(senderGives(First)).then(leave)
    .expect(state.firstSender == Cancelled and state.secondSender == Cancelled and state.thirdSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala:68-80
  run aFailureCancelsTheLaterSourcesTest = begin(Two)
    .then(ask).then(senderFails(First))
    .expect(state.end == Failed and state.secondSender == Cancelled and state.thirdSender == Cancelled and invariant)

  // The failure does not wait for the turn of its source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run aLaterFailureEndsTheStreamAtOnceTest = begin(Two)
    .then(senderFails(Third))
    .expect(state.end == Failed and state.got == 0 and state.firstSender == Cancelled and invariant)
}
