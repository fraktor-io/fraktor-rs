// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What an actor does with a selection that it receives as a message (#3040). The elements may come
// from another system, and nobody has read them before.
//
// - The lookup of a name reads its uid. A uid that is no number fails the receiving actor.
// - A lookup that finds nobody makes the empty reference, whose path holds every element of the
//   selection. An element that is no name fails the actor there, whatever the message is.
// - After a fan-out there is no empty reference, so only the lookup can fail.
// - A failure is one of the actor. Its supervisor decides, and the actor goes on with a resume.
//
// The selection has a head and a rest of at most one element. The receiving actor has one child,
// and the child has none.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:399-403, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:603-607, actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:231-232, actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:356-363, actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:209-269, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:230-243
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSelectionSpec.scala:100-189
// Differences: none.
module malformed_selection_contract {
  // fraktor-added: a bound on the selections of one walk.
  pure val MOST: int = 4

  // What the first element is: the name of the child, a name that nobody has, a name with a uid
  // that is no number, or a text with a `/`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:356-363
  type Head = Child | Nobody | BadUid | Separator

  // What follows the first element. `NobodyRest` is a name that nobody has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:209-269
  type Rest = NoRest | NobodyRest | BadUidRest | SeparatorRest

  // fraktor-added: any message, and the one that an empty reference answers.
  type Payload = Ping | Identify

  // fraktor-added: one received selection.
  type Selection = { head: Head, rest: Rest, payload: Payload, fannedOut: bool }

  // Where the last selection ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:209-269
  type Outcome = NothingSent | Reached | DeadLetter | AnsweredNobody | Dropped | FailedOnUid | FailedOnSeparator

  // fraktor-added: one record for the last selection, its outcome, and the failures so far.
  type State = { last: Selection, outcome: Outcome, sent: int, failures: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no selection has arrived.
  pure val initial: State = {
    last: { head: Child, rest: NoRest, payload: Ping, fannedOut: false },
    outcome: NothingSent,
    sent: 0,
    failures: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-692
  pure def atEmptyReference(payload: Payload): Outcome =
    match payload { | Ping => DeadLetter | Identify => AnsweredNobody }

  // The path reads the elements from the first to the last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:231-232
  pure def unresolved(s: Selection): Outcome =
    if (s.fannedOut) Dropped
    else if (s.head == Separator) FailedOnSeparator
    else match s.rest {
      | BadUidRest => FailedOnUid
      | SeparatorRest => FailedOnSeparator
      | NoRest => atEmptyReference(s.payload)
      | NobodyRest => atEmptyReference(s.payload)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:230-243
  pure def resolved(s: Selection): Outcome = match s.head {
    | BadUid => FailedOnUid
    | Nobody => unresolved(s)
    | Separator => unresolved(s)
    | Child => match s.rest {
      | NoRest => Reached
      | BadUidRest => FailedOnUid
      | NobodyRest => unresolved(s)
      | SeparatorRest => unresolved(s)
    }
  }

  // fraktor-added: whether an outcome is a failure of the actor.
  pure def isFailure(outcome: Outcome): bool = outcome.in(Set(FailedOnUid, FailedOnSeparator))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:603-607
  pure def ended(s: State, selection: Selection, outcome: Outcome): State = {
    last: selection,
    outcome: outcome,
    sent: s.sent + 1,
    failures: s.failures + if (isFailure(outcome)) 1 else 0,
  }

  // fraktor-added: no selection has arrived.
  action init: bool = state' = initial

  // fraktor-added: a named run picks its selection.
  action receiveThis(selection: Selection): bool = all {
    state.sent < MOST,
    state' = ended(state, selection, resolved(selection)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:603-607
  action receive: bool = {
    nondet pickedHead = Set(Child, Nobody, BadUid, Separator).oneOf()
    nondet pickedRest = Set(NoRest, NobodyRest, BadUidRest, SeparatorRest).oneOf()
    nondet pickedPayload = Set(Ping, Identify).oneOf()
    nondet pickedFanOut = Set(true, false).oneOf()
    receiveThis({ head: pickedHead, rest: pickedRest, payload: pickedPayload, fannedOut: pickedFanOut })
  }

  // fraktor-added: nothing is left to do, and nothing changes.
  action idle: bool = all { state.sent >= MOST, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { receive, idle }

  // fraktor-added: negative control, a malformed element is a dead letter like a missing actor.
  action mutantMalformedIsDeadLetter: bool = {
    nondet pickedHead = Set(BadUid, Separator).oneOf()
    all {
      state.sent < MOST,
      state' = ended(state, { head: pickedHead, rest: NoRest, payload: Ping, fannedOut: false }, DeadLetter),
    }
  }

  // fraktor-added: negative control, an `Identify` is answered before the path is made.
  action mutantIdentifySkipsThePath: bool = {
    nondet pickedRest = Set(BadUidRest, SeparatorRest).oneOf()
    all {
      state.sent < MOST,
      state' = ended(state, { head: Nobody, rest: pickedRest, payload: Identify, fannedOut: false }, AnsweredNobody),
    }
  }

  // fraktor-added: the walks that the first negative control is in.
  action mutantStepMalformedIsDeadLetter: bool = any { step, mutantMalformedIsDeadLetter }

  // fraktor-added: the walks that the second negative control is in.
  action mutantStepIdentifySkipsThePath: bool = any { step, mutantIdentifySkipsThePath }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:356-363
  val noEmptyReferenceForAMalformedElement: bool =
    state.outcome.in(Set(DeadLetter, AnsweredNobody)) implies and {
      not(state.last.head.in(Set(BadUid, Separator))),
      not(state.last.rest.in(Set(BadUidRest, SeparatorRest))),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:399-403
  val theLookupReadsTheUid: bool =
    (state.sent > 0 and state.last.head == BadUid) implies state.outcome == FailedOnUid

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:230-235
  val noEmptyReferenceAfterAFanOut: bool =
    state.last.fannedOut implies not(state.outcome.in(Set(DeadLetter, AnsweredNobody, FailedOnSeparator)))

  // fraktor-added: a well-formed selection never fails the actor.
  val onlyAMalformedElementFails: bool = isFailure(state.outcome) implies or {
    state.last.head.in(Set(BadUid, Separator)),
    state.last.rest.in(Set(BadUidRest, SeparatorRest)),
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    noEmptyReferenceForAMalformedElement,
    theLookupReadsTheUid,
    noEmptyReferenceAfterAFanOut,
    onlyAMalformedElementFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:399-403
  run theActorGoesOnAfterAFailureTest = init
    .then(receiveThis({ head: BadUid, rest: NoRest, payload: Ping, fannedOut: true }))
    .expect(state.outcome == FailedOnUid and state.failures == 1 and invariant)
    .then(receiveThis({ head: Separator, rest: NoRest, payload: Identify, fannedOut: false }))
    .expect(state.outcome == FailedOnSeparator and state.failures == 2 and invariant)
    .then(receiveThis({ head: Child, rest: NoRest, payload: Ping, fannedOut: false }))
    .expect(state.outcome == Reached and state.failures == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:230-235
  run aFanOutHidesTheSeparatorTest = init
    .then(receiveThis({ head: Separator, rest: NoRest, payload: Ping, fannedOut: true }))
    .expect(state.outcome == Dropped and state.failures == 0 and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantMalformedIsDeadLetterTest = init
    .then(mutantMalformedIsDeadLetter).expect(not(noEmptyReferenceForAMalformedElement))

  // fraktor-added: the second negative control breaks the contract.
  run mutantIdentifySkipsThePathTest = init
    .then(mutantIdentifySkipsThePath).expect(not(noEmptyReferenceForAMalformedElement))
}
