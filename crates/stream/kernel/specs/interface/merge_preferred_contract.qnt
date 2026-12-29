// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receiver of a `MergePreferred` with one preferred and two secondary inputs see.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:189-314, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-978, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1382, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePreferredSpec.scala:25-123, stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:55-101
// Differences: none.
//
// Every step runs until the graph rests. The stage grabs an element as soon as it may emit it, so an
// element that waits for the receiver is in the queue of `emit`, and a blocked one is still at its input.
// A secondary element that came first is therefore emitted before a preferred one that came later.
module merge_preferred_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:262
  pure val MAX_EMITTING = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:189-198
  type Port = Preferred | First | Second

  // fraktor-added: the input whose element the receiver got last.
  type From = Nowhere | FromPreferred | FromFirst | FromSecond

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  type Sender = Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:216-223
  type Receiver = Receiving | Completed | Failed | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:237-314
  type State = {
    // fraktor-added: what a replay compares.
    got: int, last: From, end: Receiver,
    preferredSender: Sender, firstSender: Sender, secondSender: Sender,
    preferredAsked: bool, firstAsked: bool, secondAsked: bool,
    // The stage: its option, the demand of the receiver, the queue of `emit` (the secondary elements stand
    // before the preferred ones, and `secondFirst` orders them when both wait), and the blocked elements at
    // the inputs.
    eager: bool, demand: bool, firstWaits: bool, secondWaits: bool, secondFirst: bool,
    preferredEmitting: int, completionWaits: bool,
    preferredBlocked: bool, firstBlocked: bool, secondBlocked: bool,
    // fraktor-added: a secondary element passed a preferred one, and the stage has
    // emitted both secondary elements after its completion.
    overtaken: bool, late: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ eager: bool })
    | Ask
    | Leave
    | SenderGives({ port: Port })
    | SenderCompletes({ port: Port })
    | SenderFails({ port: Port })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:244-247
  pure def initial(eager: bool): State = {
    got: 0, last: Nowhere, end: Receiving,
    preferredSender: Sending, firstSender: Sending, secondSender: Sending,
    preferredAsked: true, firstAsked: true, secondAsked: true,
    eager: eager, demand: false, firstWaits: false, secondWaits: false, secondFirst: false,
    preferredEmitting: 0, completionWaits: false,
    preferredBlocked: false, firstBlocked: false, secondBlocked: false,
    overtaken: false, late: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1278-1282
  pure def nothingWaits(s: State): bool =
    not(s.firstWaits) and not(s.secondWaits) and s.preferredEmitting == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:251-254
  pure def asking(s: State): State = {
    ...s,
    preferredAsked: s.preferredSender == Sending and not(s.preferredBlocked),
    firstAsked: s.firstSender == Sending and not(s.firstBlocked) and not(s.firstWaits),
    secondAsked: s.secondSender == Sending and not(s.secondBlocked) and not(s.secondWaits),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1244
  pure def pushed(s: State, from: From): State = { ...s, demand: false, got: s.got + 1, last: from }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1272-1276
  pure def firstQueued(s: State): State =
    { ...s, firstWaits: true, secondFirst: s.secondWaits, overtaken: s.overtaken or s.preferredEmitting > 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1272-1276
  pure def secondQueued(s: State): State =
    { ...s, secondWaits: true, secondFirst: false, overtaken: s.overtaken or s.preferredEmitting > 0 }

  // The completion of the stage waits in the same queue. The elements that a follow-up emits go behind it,
  // and then `dequeueHeadAndAddToTail` hangs it behind the first of them, which cuts off the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1333
  pure def keepsOnlyOne(s: State): bool = s.completionWaits

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:285-292
  pure def secondariesEmitted(s: State): State = {
    val second = s.secondBlocked and not(s.firstBlocked and keepsOnlyOne(s))
    {
      ...s, firstBlocked: false, secondBlocked: false,
      firstWaits: s.firstBlocked, secondWaits: second, secondFirst: false,
      late: s.completionWaits and s.firstBlocked and second,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:274-275
  pure def preferredQueued(s: State): State =
    { ...s, preferredBlocked: false, preferredEmitting: s.preferredEmitting + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:279-283
  pure def preferredEmitted(s: State): State =
    if (s.preferredBlocked) preferredQueued(s)
    else if (s.preferredEmitting == 0) secondariesEmitted(s)
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:269-277
  pure def preferredArrived(s: State): State =
    if (s.preferredEmitting == MAX_EMITTING) { ...s, preferredBlocked: true }
    else if (s.demand) pushed(s, FromPreferred)
    else preferredQueued(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:302-307
  pure def firstArrived(s: State): State =
    if (s.preferredEmitting > 0) { ...s, firstBlocked: true }
    else if (s.demand) pushed(s, FromFirst)
    else firstQueued(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:302-307
  pure def secondArrived(s: State): State =
    if (s.preferredEmitting > 0) { ...s, secondBlocked: true }
    else if (s.demand) pushed(s, FromSecond)
    else secondQueued(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1345-1352
  pure def headEmitted(s: State): State =
    if (s.firstWaits and not(s.secondWaits and s.secondFirst)) pushed({ ...s, firstWaits: false }, FromFirst)
    else if (s.secondWaits) pushed({ ...s, secondWaits: false }, FromSecond)
    else if (s.preferredEmitting == 0) s
    else {
      val sent = pushed({ ...s, preferredEmitting: s.preferredEmitting - 1 }, FromPreferred)
      preferredEmitted(sent)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1296-1306
  pure def ended(s: State): State =
    if (s.completionWaits and nothingWaits(s)) { ...s, completionWaits: false, end: Completed } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def dismissed(sender: Sender): Sender = if (sender == Sending) Cancelled else sender

  // A cancellation throws an element away only when its sender has not finished.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def inputsCancelled(s: State): State = {
    ...s,
    preferredSender: dismissed(s.preferredSender),
    firstSender: dismissed(s.firstSender),
    secondSender: dismissed(s.secondSender),
    preferredBlocked: s.preferredBlocked and s.preferredSender == Finished,
    firstBlocked: s.firstBlocked and s.firstSender == Finished,
    secondBlocked: s.secondBlocked and s.secondSender == Finished,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1339-1343
  pure def emptied(s: State): State = {
    ...s, demand: false, firstWaits: false, secondWaits: false, secondFirst: false,
    preferredEmitting: 0, completionWaits: false,
    preferredBlocked: false, firstBlocked: false, secondBlocked: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:957-978
  pure def stageCompleted(s: State): State = {
    val completing = { ...inputsCancelled(s), completionWaits: true }
    ended(completing)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:223
  pure def left(s: State): State = { ...emptied(inputsCancelled(s)), end: Left }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:955
  pure def stageFailed(s: State): State = { ...emptied(inputsCancelled(s)), end: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:239-242
  pure def allFinished(s: State): bool =
    s.preferredSender == Finished and s.firstSender == Finished and s.secondSender == Finished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:239-242
  pure def inputFinished(s: State): State = if (s.eager or allFinished(s)) stageCompleted(s) else s

  // fraktor-added: the sender of an input.
  pure def senderOf(s: State, port: Port): Sender = match port {
    | Preferred => s.preferredSender
    | First => s.firstSender
    | Second => s.secondSender
  }

  // fraktor-added: whether the stage has asked an input for an element.
  pure def isAsked(s: State, port: Port): bool = match port {
    | Preferred => s.preferredAsked
    | First => s.firstAsked
    | Second => s.secondAsked
  }

  // fraktor-added: the sender of an input has ended.
  pure def withSender(s: State, port: Port, sender: Sender): State = match port {
    | Preferred => { ...s, preferredSender: sender }
    | First => { ...s, firstSender: sender }
    | Second => { ...s, secondSender: sender }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:265-311
  pure def arrived(s: State, port: Port): State = match port {
    | Preferred => preferredArrived(s)
    | First => firstArrived(s)
    | Second => secondArrived(s)
  }

  // The steps name every state in between: Apalache copies an argument to each place that reads it, but
  // evaluates a `val` once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1345-1352
  pure def afterAsk(s: State): State = {
    val pulled = { ...s, demand: true }
    val sent = headEmitted(pulled)
    val settled = ended(sent)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:265-311
  pure def afterElement(s: State, port: Port): State = {
    val taken = arrived(s, port)
    asking(taken)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:268
  pure def afterCompletion(s: State, port: Port): State = {
    val finished = withSender(s, port, Finished)
    val settled = inputFinished(finished)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:75-101
  pure def afterFailure(s: State, port: Port): State = {
    val broken = withSender(s, port, Broke)
    val settled = stageFailed(broken)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:223
  pure def afterLeaving(s: State): State = {
    val settled = left(s)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:206-207
  action begin(eager: bool): bool = all { state' = initial(eager), lastAction' = Begin({ eager: eager }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:206-207
  action init: bool = {
    nondet eager = Set(true, false).oneOf()
    begin(eager)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1345-1352
  action ask: bool = all {
    state.end == Receiving, not(state.demand),
    state' = afterAsk(state), lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:249
  action leave: bool = all {
    state.end == Receiving,
    state' = afterLeaving(state), lastAction' = Leave,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:265-311
  action senderGives(port: Port): bool = all {
    isAsked(state, port),
    state' = afterElement(state, port), lastAction' = SenderGives({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:268
  action senderCompletes(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterCompletion(state, port), lastAction' = SenderCompletes({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:75-101
  action senderFails(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterFailure(state, port), lastAction' = SenderFails({ port: port }),
  }

  // fraktor-added: one of the senders acts.
  action senderActs: bool = {
    nondet port = Set(Preferred, First, Second).oneOf()
    any { senderGives(port), senderCompletes(port), senderFails(port) }
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.end != Receiving, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, leave, senderActs, idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:262-271
  val atMostTwoPreferredWait: bool = state.preferredEmitting >= 0 and state.preferredEmitting <= MAX_EMITTING

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:302-307
  val noSecondaryPassesAPreferred: bool = not(state.overtaken)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:279-283
  val onlyThePreferredBlocks: bool = and {
    state.preferredBlocked implies state.preferredEmitting == MAX_EMITTING,
    (state.firstBlocked or state.secondBlocked) implies state.preferredEmitting > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1244
  val aDemandIsServedAtOnce: bool = state.demand implies nothingWaits(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:251-254
  val aWaitingInputIsNotAsked: bool = and {
    state.preferredAsked implies not(state.preferredBlocked),
    state.firstAsked implies not(state.firstWaits),
    state.secondAsked implies not(state.secondWaits),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:239-242
  val completesWithItsInputs: bool =
    (state.completionWaits or state.end == Completed) ==
    (state.end.in(Set(Receiving, Completed)) and (allFinished(state) or (state.eager and
      Set(state.preferredSender, state.firstSender, state.secondSender).contains(Finished))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1296-1306
  val completesBehindItsElements: bool = and {
    state.completionWaits implies not(nothingWaits(state)),
    state.end == Completed implies nothingWaits(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  val aCancelledInputHasNoElement: bool = and {
    state.preferredBlocked implies state.preferredSender != Cancelled,
    state.firstBlocked implies state.firstSender != Cancelled,
    state.secondBlocked implies state.secondSender != Cancelled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1333
  val atMostOneSecondaryIsLate: bool = not(state.late)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:75-101
  val aFailureEndsTheStream: bool =
    Set(state.preferredSender, state.firstSender, state.secondSender).contains(Broke) == (state.end == Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:961-977
  val anEndedStageHasNoSender: bool =
    (state.completionWaits or state.end != Receiving) implies
    not(Set(state.preferredSender, state.firstSender, state.secondSender).contains(Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:210-314
  val invariant: bool = and {
    atMostTwoPreferredWait,
    noSecondaryPassesAPreferred,
    onlyThePreferredBlocks,
    aDemandIsServedAtOnce,
    aWaitingInputIsNotAsked,
    completesWithItsInputs,
    completesBehindItsElements,
    aCancelledInputHasNoElement,
    atMostOneSecondaryIsLate,
    aFailureEndsTheStream,
    anEndedStageHasNoSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePreferredSpec.scala:42-62
  run preferredGoesFirstTest = begin(false)
    .then(senderGives(Preferred)).then(senderGives(First)).then(senderGives(Second))
    .then(senderGives(Preferred)).then(senderGives(Preferred))
    .expect(state.preferredBlocked and state.firstBlocked and state.secondBlocked and invariant)
    .then(ask).then(ask).then(ask)
    .expect(state.last == FromPreferred and state.got == 3 and state.firstWaits and state.secondWaits and not(state.secondFirst) and invariant)
    .then(ask).expect(state.last == FromFirst and state.firstAsked and invariant)
    .then(ask).expect(state.last == FromSecond and state.secondAsked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:302-307
  run anEarlierSecondaryStaysFirstTest = begin(false)
    .then(senderGives(Second)).then(senderGives(First)).then(senderGives(Preferred))
    .expect(state.firstWaits and state.secondWaits and state.secondFirst and state.preferredEmitting == 1 and invariant)
    .then(ask).expect(state.last == FromSecond and invariant)
    .then(senderGives(Second)).expect(state.secondBlocked and invariant)
    .then(ask).expect(state.last == FromFirst and invariant)
    .then(ask).expect(state.last == FromPreferred and state.secondWaits and not(state.firstWaits) and invariant)
    .then(ask).expect(state.last == FromSecond and state.got == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1244
  run aWaitingDemandIsServedAtOnceTest = begin(false)
    .then(ask).then(senderGives(First)).expect(state.last == FromFirst and state.firstAsked and invariant)
    .then(ask).then(senderGives(Preferred)).expect(state.last == FromPreferred and invariant)
    .then(ask).then(senderGives(Second)).expect(state.last == FromSecond and state.got == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePreferredSpec.scala:64-85
  run completesWithTheLastInputTest = begin(false)
    .then(senderCompletes(Preferred)).then(senderGives(First)).then(senderCompletes(First))
    .expect(state.end == Receiving and state.secondAsked and invariant)
    .then(senderCompletes(Second)).expect(state.completionWaits and invariant)
    .then(ask).expect(state.last == FromFirst and state.end == Completed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:56-59
  run emptyInputsCompleteAtOnceTest = begin(false)
    .then(senderCompletes(First)).then(senderCompletes(Second)).then(senderCompletes(Preferred))
    .expect(state.end == Completed and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:239-242
  run eagerCompletionTakesNoMoreTest = begin(true)
    .then(senderGives(Preferred)).then(senderGives(First)).then(senderGives(Second)).then(senderCompletes(Second))
    .expect(state.firstSender == Cancelled and state.end == Receiving and invariant)
    .then(ask).expect(state.last == FromPreferred and state.secondWaits and not(state.firstWaits) and invariant)
    .then(ask).expect(state.last == FromSecond and state.end == Completed and state.got == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:239-242
  run eagerPreferredCompletesTest = begin(true)
    .then(ask).then(senderCompletes(Preferred))
    .expect(state.end == Completed and state.firstSender == Cancelled and invariant)

  // Pekko loses the element of the second input here.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1333
  run onlyOneSecondaryIsLateTest = begin(false)
    .then(senderGives(Preferred)).then(senderGives(First)).then(senderGives(Second))
    .then(senderCompletes(First)).then(senderCompletes(Second)).then(senderCompletes(Preferred))
    .expect(state.end == Receiving and state.completionWaits and invariant)
    .then(ask).expect(state.last == FromPreferred and state.firstWaits and not(state.secondWaits) and invariant)
    .then(ask).expect(state.last == FromFirst and state.end == Completed and state.got == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1333
  run aBlockedPreferredIsLateTest = begin(false)
    .then(senderGives(Preferred)).then(senderGives(Preferred)).then(senderGives(Preferred))
    .then(senderCompletes(First)).then(senderCompletes(Second)).then(senderCompletes(Preferred))
    .then(ask).then(ask).expect(state.end == Receiving and invariant)
    .then(ask).expect(state.got == 3 and state.end == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:75-101
  run aFailureDropsTheQueueTest = begin(false)
    .then(senderGives(Preferred)).then(senderGives(First)).then(senderFails(Second))
    .expect(state.end == Failed and state.got == 0 and state.preferredSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:75-101
  run aFailureOfThePreferredTest = begin(true)
    .then(ask).then(senderFails(Preferred))
    .expect(state.end == Failed and state.firstSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:223
  run leavingCancelsTheInputsTest = begin(false)
    .then(senderGives(Preferred)).then(senderCompletes(First)).then(leave)
    .expect(state.end == Left and state.preferredSender == Cancelled and state.secondSender == Cancelled and invariant)
}
