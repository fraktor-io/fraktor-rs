// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between an actor that has handled a message, or was resumed after one, and the drop
// of that message (#3907).
//
// Pekko sets `currentMessage` to `null` once `receive` returns, and leaves the message to the
// garbage collector. A message that failed the actor stays the current one until the next
// envelope takes its place. Rust drops both on the thread that runs the actor, and a `Drop` of
// the user may panic. Every value of this model does.
//
// The panic of a drop is published as an `Error` of the actor. It is no failure: no supervisor
// decides on it, and the actor goes on with its state. A `receive` that panics still is one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:603-609, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorHierarchySpec.scala:817-831
// Differences: a message may fail as it is dropped, which the garbage collector never does.
module handled_message_drop_rules {
  // fraktor-added: how the last reference to a value goes. A message of `tell` is `Told`, one in the envelope of a selection is `Selected`, and one that failed the actor is `Failed`.
  type Place = Told | Selected | Failed

  // fraktor-added: how `receive` fails.
  type Failing = Returned | Panicked

  // fraktor-added: what the messages of an actor show outside.
  type Contract = {
    isStarted: bool,
    handled: int,
    failures: int,
    keepsFailed: bool,
    dropped: Place -> int,
    errors: Place -> int,
    decisions: int,
    instances: int,
    othersRun: bool,
  }

  // fraktor-added: every handled message is gone, and of those that failed the actor at most the last one is left.
  pure def onlyTheFailedMessageStays(c: Contract): bool = and {
    c.dropped.get(Told) + c.dropped.get(Selected) == c.handled,
    c.dropped.get(Failed) + (if (c.keepsFailed) 1 else 0) == c.failures,
  }

  // fraktor-added: the panic of each drop is published once.
  pure def everyPanicIsPublished(c: Contract): bool = c.errors == c.dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def onlyReceiveFailsTheActor(c: Contract): bool = c.decisions == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  pure def actorGoesOn(c: Contract): bool = c.instances == (if (c.isStarted) 1 else 0)

  // fraktor-added: the drop of one message never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    onlyTheFailedMessageStays(c),
    everyPanicIsPublished(c),
    onlyReceiveFailsTheActor(c),
    actorGoesOn(c),
    systemGoesOn(c),
  }
}

module handled_message_drop_boundary {
  import handled_message_drop_rules.*

  // fraktor-added: every place where the last reference to a value goes.
  pure val PLACES: Set[Place] = Set(Told, Selected, Failed)

  // fraktor-added: whether the actor runs. It is `Gone` when a panic has left it.
  type Progress = Unstarted | Running | Gone

  // fraktor-added: the actor, and what the system has shown of its messages.
  type State = {
    progress: Progress,
    keepsFailed: bool,
    failures: int,
    handled: int,
    answers: int,
    dropped: Place -> int,
    errors: Place -> int,
    decisions: int,
    childDecisions: int,
    instances: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    keepsFailed: false,
    failures: 0,
    handled: 0,
    answers: 0,
    dropped: PLACES.mapBy(_ => 0),
    errors: PLACES.mapBy(_ => 0),
    decisions: 0,
    childDecisions: 0,
    instances: 0,
    othersRun: true,
  }

  // fraktor-added: the actor has started and has got no message.
  pure def fresh: State = { ...initial, progress: Running, instances: 1 }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    isStarted: s.progress != Unstarted,
    handled: s.handled,
    failures: s.failures,
    keepsFailed: s.keepsFailed,
    dropped: s.dropped,
    errors: s.errors,
    decisions: s.decisions,
    instances: s.instances,
    othersRun: s.othersRun,
  }

  // fraktor-added: drops one value of `place` outside of the catcher or without a word.
  pure def lost(s: State, place: Place): State = { ...s, dropped: s.dropped.setBy(place, n => n + 1) }

  // fraktor-added: drops one value of `place` under the catcher.
  pure def released(s: State, place: Place): State = {
    ...lost(s, place),
    errors: s.errors.setBy(place, n => n + 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def withoutFailed(s: State): State =
    if (s.keepsFailed) { ...released(s, Failed), keepsFailed: false } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def behindHandled(s: State, place: Place): State = {
    val gone = released(withoutFailed(s), place)
    { ...gone, handled: s.handled + 1 }
  }

  // fraktor-added: the actor has answered a message without a value.
  pure def behindAnswer(s: State): State = { ...withoutFailed(s), answers: s.answers + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  pure def behindFailure(s: State): State = {
    ...withoutFailed(s),
    keepsFailed: true,
    failures: s.failures + 1,
    decisions: s.decisions + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  pure def behindFailureOfChild(s: State): State = {
    ...withoutFailed(s),
    childDecisions: s.childDecisions + 1,
  }

  // fraktor-added: the panic of a drop leaves the actor, and ends the process.
  pure def escaped(s: State): State = { ...s, progress: Gone, othersRun: false }

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts the actor under a supervisor that resumes it.
  action start: bool = all {
    state.progress == Unstarted,
    state' = fresh,
  }

  // fraktor-added: the actor handles a message with a value.
  action handleOf(place: Place): bool = all {
    state.progress == Running,
    state' = behindHandled(state, place),
  }

  // fraktor-added: the actor handles a message of either kind.
  action handle: bool = {
    nondet place = Set(Told, Selected).oneOf()
    handleOf(place)
  }

  // fraktor-added: the actor handles a message whose drop does nothing.
  action answer: bool = all {
    state.progress == Running,
    state' = behindAnswer(state),
  }

  // fraktor-added: `receive` fails with a message that holds a value, and the supervisor resumes the actor.
  action failWith(failing: Failing): bool = all {
    state.progress == Running,
    Set(Returned, Panicked).contains(failing),
    state' = behindFailure(state),
  }

  // fraktor-added: `receive` fails in either way.
  action failReceive: bool = {
    nondet failing = Set(Returned, Panicked).oneOf()
    failWith(failing)
  }

  // fraktor-added: a child fails, and its failure becomes the current message of the actor.
  action failChild: bool = all {
    state.progress == Running,
    state' = behindFailureOfChild(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, handle, answer, failReceive, failChild }

  // fraktor-added: stutters behind a panic that left the actor, which only a negative control reaches.
  action mutantRest: bool = all {
    state.progress == Gone,
    state' = state,
  }

  // fraktor-added: negative control, a handled message is dropped outside of the catcher (#3907).
  action mutantHandledEscapes: bool = all {
    state == fresh,
    state' = escaped({ ...lost(state, Told), handled: 1 }),
  }

  // fraktor-added: negative control, the envelope of a selection is dropped outside of the catcher.
  action mutantSelectedEscapes: bool = all {
    state == fresh,
    state' = escaped({ ...lost(state, Selected), handled: 1 }),
  }

  // fraktor-added: negative control, the next message of a resumed actor drops the failed one outside of the catcher (#3907).
  action mutantResumedEscapes: bool = all {
    state == behindFailure(fresh),
    state' = escaped({ ...lost(state, Failed), keepsFailed: false }),
  }

  // fraktor-added: negative control, the failure of a child drops the failed message outside of the catcher.
  action mutantReplacedEscapes: bool = all {
    state == behindFailure(fresh),
    state' = escaped({ ...lost(state, Failed), keepsFailed: false }),
  }

  // fraktor-added: negative control, the supervisor decides on the panic of a drop.
  action mutantDropFailsActor: bool = all {
    state == fresh,
    state' = { ...behindHandled(state, Told), decisions: 1 },
  }

  // fraktor-added: negative control, nobody hears of the panic of a drop.
  action mutantDropIsSilent: bool = all {
    state == fresh,
    state' = { ...lost(state, Told), handled: 1 },
  }

  // fraktor-added: negative control, a `receive` that panics counts as a drop that does.
  action mutantPanicPassesForDrop: bool = all {
    state == fresh,
    state' = { ...released(state, Failed), failures: 1 },
  }

  // fraktor-added: negative control, the failed message outlives the next one.
  action mutantFailedMessageStays: bool = all {
    state == behindFailure(fresh),
    state' = { ...state, answers: 1 },
  }

  // fraktor-added: walks that may take `mutantHandledEscapes`.
  action mutantStepHandledEscapes: bool = any { step, mutantHandledEscapes, mutantRest }

  // fraktor-added: walks that may take `mutantSelectedEscapes`.
  action mutantStepSelectedEscapes: bool = any { step, mutantSelectedEscapes, mutantRest }

  // fraktor-added: walks that may take `mutantResumedEscapes`.
  action mutantStepResumedEscapes: bool = any { step, mutantResumedEscapes, mutantRest }

  // fraktor-added: walks that may take `mutantReplacedEscapes`.
  action mutantStepReplacedEscapes: bool = any { step, mutantReplacedEscapes, mutantRest }

  // fraktor-added: walks that may take `mutantDropFailsActor`.
  action mutantStepDropFailsActor: bool = any { step, mutantDropFailsActor }

  // fraktor-added: walks that may take `mutantDropIsSilent`.
  action mutantStepDropIsSilent: bool = any { step, mutantDropIsSilent }

  // fraktor-added: walks that may take `mutantPanicPassesForDrop`.
  action mutantStepPanicPassesForDrop: bool = any { step, mutantPanicPassesForDrop }

  // fraktor-added: walks that may take `mutantFailedMessageStays`.
  action mutantStepFailedMessageStays: bool = any { step, mutantFailedMessageStays }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Gone,
    state.progress == Unstarted implies state == initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  run handledMessageDropsUnderCatcherTest = init
    .then(start)
    .then(handleOf(Told))
    .then(handleOf(Selected))
    .then(answer)
    .expect(state.handled == 2 and state.errors.get(Told) == 1 and state.errors.get(Selected) == 1)
    .expect(state.decisions == 0 and state.instances == 1 and state.answers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  run resumedActorDropsFailedMessageTest = init
    .then(start)
    .then(failWith(Returned))
    .expect(state.keepsFailed and state.dropped.get(Failed) == 0)
    .then(answer)
    .expect(state.errors.get(Failed) == 1 and state.answers == 1 and state.decisions == 1 and invariant)

  // fraktor-added: a second failure drops the message of the first one.
  run secondFailureDropsFirstMessageTest = init
    .then(start)
    .then(failWith(Panicked))
    .then(failWith(Returned))
    .expect(state.errors.get(Failed) == 1 and state.keepsFailed and state.decisions == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  run failureOfChildReplacesFailedMessageTest = init
    .then(start)
    .then(failWith(Returned))
    .then(failChild)
    .expect(state.errors.get(Failed) == 1 and state.childDecisions == 1 and state.decisions == 1 and invariant)

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a handled message.
  run mutantHandledEscapesTest = init
    .then(start)
    .then(mutantHandledEscapes)
    .expect(not(everyPanicIsPublished(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through a selection.
  run mutantSelectedEscapesTest = init
    .then(start)
    .then(mutantSelectedEscapes)
    .expect(state.dropped.get(Selected) == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the message of a resumed actor.
  run mutantResumedEscapesTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantResumedEscapes)
    .expect(state.dropped.get(Failed) == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the failure of a child.
  run mutantReplacedEscapesTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantReplacedEscapes)
    .expect(state.childDecisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyReceiveFailsTheActor` by a decision too many.
  run mutantDropFailsActorTest = init
    .then(start)
    .then(mutantDropFailsActor)
    .expect(not(onlyReceiveFailsTheActor(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` alone.
  run mutantDropIsSilentTest = init
    .then(start)
    .then(mutantDropIsSilent)
    .expect(not(everyPanicIsPublished(view(state))) and systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `onlyReceiveFailsTheActor` by a decision that is missing.
  run mutantPanicPassesForDropTest = init
    .then(start)
    .then(mutantPanicPassesForDrop)
    .expect(not(onlyReceiveFailsTheActor(view(state))) and not(invariant))

  // fraktor-added: negative control keeps the rules and leaves the model by an answer that drops nothing.
  run mutantFailedMessageStaysTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantFailedMessageStays)
    .expect(state.keepsFailed and state.answers == 1 and state != behindAnswer(behindFailure(fresh)))
}
