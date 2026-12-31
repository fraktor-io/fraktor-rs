// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the function of `ActorContext.askWithStatus` gets for a reply that somebody else may still hold
// (#3872).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:236-243, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-222
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:203-271
// Differences: a value that somebody else holds fails the ask, as approved (2026-12-31, #3872).
//
// `askWithStatus` matches on the reply. The value of a success and the error of a failure go to the
// function of the asker. Anything else, a value of another type included, throws, and the asker gets the
// signal `MessageAdaptionFailure`.
//
// Pekko shares every reply on the JVM, so its match never asks who else holds one. A holder therefore never
// turns a reply of the right type into an adaption failure, and never changes the error of a reply.
//
// CAUTION (2026-12-31, #3872): Pekko passes the value of a successful reply to the function of the asker, whoever
// else holds the reply (`ActorContextImpl.scala:218-243`, `askWithStatus` at `:236-243`). fraktor passes an owned
// `Res`, for which `Res: Send + 'static` is enough, and Rust cannot move a `Res` out of a message that somebody
// else holds. The function then gets the error "ask response payload is still shared and cannot be moved out by
// value" (`SharedPayloadError`) in place of the value (`GotValue`). `ActorContext::ask` differs in the same way.
// Recorded in `docs/pekko-differences/3872-ask-shared-raw-reply-payload.yaml`.
//
// `InMessage` is the `StatusReply<Message>` that a classic actor and remoting send, and `Typed` is a
// `StatusReply<Res>`. In Pekko both are one class.
module context_ask_status_reply_contract {
  // fraktor-added: every reply that a walk can send.
  pure val REPLIES: Set[Reply] =
    tuples(Set(InMessage, Typed), Set(RightValue, OtherValue, AnError, NoStatus), Set(Nobody, HoldsReply, HoldsValue))
      .map(((form, content, holder)) => { form: form, content: content, holder: holder })
      .filter(r => r.holder == HoldsValue implies (r.form == InMessage and Set(RightValue, OtherValue).contains(r.content)))

  // fraktor-added: Rust keeps the type argument that the JVM erases.
  type Form = InMessage | Typed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:238-243
  type Content = RightValue | OtherValue | AnError | NoStatus

  // fraktor-added: who holds the reply, or the value in its `Message`, besides the asker.
  type Holder = Nobody | HoldsReply | HoldsValue

  // fraktor-added: one reply.
  type Reply = { form: Form, content: Content, holder: Holder }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:238-243
  type Outcome = NotAsked | Waiting | GotValue | GotError | SharedPayloadError | AdaptionFailed

  // fraktor-added: the last reply, and what the asker got for it.
  type State = { reply: Reply, outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an asker that has not asked yet. Its reply says nothing.
  pure val initial: State = { reply: { form: Typed, content: NoStatus, holder: Nobody }, outcome: NotAsked }

  // Pekko has no `SharedPayloadError`: see the difference at the top of the file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:238-243
  pure def outcomeOf(r: Reply): Outcome =
    match r.content {
      | RightValue => if (r.holder == Nobody) GotValue else SharedPayloadError
      | AnError => GotError
      | _ => AdaptionFailed
    }

  // fraktor-added: the start of a walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:209-212
  action ask: bool = all {
    state.outcome != Waiting,
    state' = { ...state, outcome: Waiting },
  }

  // fraktor-added: a reply ends the ask with `outcome`.
  action endsWith(r: Reply, outcome: Outcome): bool = all {
    state.outcome == Waiting,
    state' = { reply: r, outcome: outcome },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:221-223
  action answer: bool = {
    nondet reply = REPLIES.oneOf()
    endsWith(reply, outcomeOf(reply))
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, answer }

  // fraktor-added: negative control, the asker from before #3872, for which a held value has another type.
  action mutantHeldValueHasAnotherType: bool = {
    nondet reply = REPLIES.filter(r => r.content == RightValue and r.holder != Nobody).oneOf()
    endsWith(reply, AdaptionFailed)
  }

  // fraktor-added: negative control, an asker that takes a held value of another type for a held one of its own.
  action mutantAnotherTypeIsOnlyHeld: bool = {
    nondet reply = REPLIES.filter(r => r.content == OtherValue and r.holder != Nobody).oneOf()
    endsWith(reply, SharedPayloadError)
  }

  // fraktor-added: negative control, an asker that gets the error of a held reply only as a failure to take it.
  action mutantHeldErrorIsLost: bool = {
    nondet reply = REPLIES.filter(r => r.content == AnError and r.holder != Nobody).oneOf()
    endsWith(reply, SharedPayloadError)
  }

  // fraktor-added: negative control, an asker that gets the shared-payload error for a value that nobody else holds.
  action mutantOwnValueIsShared: bool = {
    nondet reply = REPLIES.filter(r => r.content == RightValue and r.holder == Nobody).oneOf()
    endsWith(reply, SharedPayloadError)
  }

  // fraktor-added: negative control, an asker that gets a held value, which no `Res` without `Clone` allows.
  action mutantHeldValueArrives: bool = {
    nondet reply = REPLIES.filter(r => r.content == RightValue and r.holder != Nobody).oneOf()
    endsWith(reply, GotValue)
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepHeldValueHasAnotherType: bool = any { step, mutantHeldValueHasAnotherType }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAnotherTypeIsOnlyHeld: bool = any { step, mutantAnotherTypeIsOnlyHeld }

  // fraktor-added: walks that may take the mutant.
  action mutantStepHeldErrorIsLost: bool = any { step, mutantHeldErrorIsLost }

  // fraktor-added: walks that may take the mutant.
  action mutantStepOwnValueIsShared: bool = any { step, mutantOwnValueIsShared }

  // fraktor-added: walks that may take the mutant.
  action mutantStepHeldValueArrives: bool = any { step, mutantHeldValueArrives }

  // fraktor-added: whether the last ask has ended.
  val answered: bool = state.outcome != NotAsked and state.outcome != Waiting

  // Exactly the values of another type, and what is no status reply, fail in the asker.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:238-243
  val onlyAnotherTypeFailsTheAdaption: bool =
    answered implies (state.outcome == AdaptionFailed iff Set(OtherValue, NoStatus).contains(state.reply.content))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:226-271
  val anErrorIsAlwaysTheErrorOfTheReply: bool =
    answered implies (state.outcome == GotError iff state.reply.content == AnError)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:203-224
  val aValueArrivesWhenNobodyElseHoldsIt: bool =
    answered implies (state.outcome == GotValue iff (state.reply.content == RightValue and state.reply.holder == Nobody))

  // fraktor-added: the recorded difference (#3872), and nothing else, ends in the shared-payload error.
  val onlyAHeldValueIsShared: bool =
    answered implies (state.outcome == SharedPayloadError iff (state.reply.content == RightValue and state.reply.holder != Nobody))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:236-243
  val invariant: bool = and {
    onlyAnotherTypeFailsTheAdaption, anErrorIsAlwaysTheErrorOfTheReply, aValueArrivesWhenNobodyElseHoldsIt, onlyAHeldValueIsShared,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:203-224
  run aValueIsTheOutcomeTest = init
    .then(ask).then(endsWith({ form: Typed, content: RightValue, holder: Nobody }, outcomeOf({ form: Typed, content: RightValue, holder: Nobody })))
    .expect(state.outcome == GotValue and invariant)
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: Nobody }, outcomeOf({ form: InMessage, content: RightValue, holder: Nobody })))
    .expect(state.outcome == GotValue and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextAskSpec.scala:226-271
  run anErrorIsTheOutcomeTest = init
    .then(ask).then(endsWith({ form: Typed, content: AnError, holder: Nobody }, outcomeOf({ form: Typed, content: AnError, holder: Nobody })))
    .expect(state.outcome == GotError and invariant)
    .then(ask).then(endsWith({ form: InMessage, content: AnError, holder: Nobody }, outcomeOf({ form: InMessage, content: AnError, holder: Nobody })))
    .expect(state.outcome == GotError and invariant)

  // Pekko delivers the value here. The error in its place is the recorded difference (#3872).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:238-243
  run aHeldValueIsNoAdaptionFailureTest = init
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: HoldsReply }, outcomeOf({ form: InMessage, content: RightValue, holder: HoldsReply })))
    .expect(state.outcome == SharedPayloadError and invariant)
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: HoldsValue }, outcomeOf({ form: InMessage, content: RightValue, holder: HoldsValue })))
    .expect(state.outcome == SharedPayloadError and invariant)
    .then(ask).then(endsWith({ form: Typed, content: RightValue, holder: HoldsReply }, outcomeOf({ form: Typed, content: RightValue, holder: HoldsReply })))
    .expect(state.outcome == SharedPayloadError and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:240
  run aHeldErrorIsTheOutcomeTest = init
    .then(ask).then(endsWith({ form: InMessage, content: AnError, holder: HoldsReply }, outcomeOf({ form: InMessage, content: AnError, holder: HoldsReply })))
    .expect(state.outcome == GotError and invariant)
    .then(ask).then(endsWith({ form: Typed, content: AnError, holder: HoldsReply }, outcomeOf({ form: Typed, content: AnError, holder: HoldsReply })))
    .expect(state.outcome == GotError and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:242
  run anotherTypeIsAnAdaptionFailureTest = init
    .then(ask).then(endsWith({ form: InMessage, content: OtherValue, holder: Nobody }, outcomeOf({ form: InMessage, content: OtherValue, holder: Nobody })))
    .expect(state.outcome == AdaptionFailed and invariant)
    .then(ask).then(endsWith({ form: InMessage, content: OtherValue, holder: HoldsValue }, outcomeOf({ form: InMessage, content: OtherValue, holder: HoldsValue })))
    .expect(state.outcome == AdaptionFailed and invariant)
    .then(ask).then(endsWith({ form: InMessage, content: NoStatus, holder: HoldsReply }, outcomeOf({ form: InMessage, content: NoStatus, holder: HoldsReply })))
    .expect(state.outcome == AdaptionFailed and invariant)

  // fraktor-added: negative control, the asker from before #3872 breaks the invariant.
  run bugHeldValueHasAnotherTypeTest = init
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: HoldsReply }, AdaptionFailed))
    .expect(not(onlyAnotherTypeFailsTheAdaption) and not(invariant))

  // fraktor-added: negative control, another type that passes for a held value breaks the invariant.
  run bugAnotherTypeIsOnlyHeldTest = init
    .then(ask).then(endsWith({ form: InMessage, content: OtherValue, holder: HoldsReply }, SharedPayloadError))
    .expect(not(onlyAnotherTypeFailsTheAdaption) and not(invariant))

  // fraktor-added: negative control, a lost error breaks the invariant.
  run bugHeldErrorIsLostTest = init
    .then(ask).then(endsWith({ form: Typed, content: AnError, holder: HoldsReply }, SharedPayloadError))
    .expect(not(anErrorIsAlwaysTheErrorOfTheReply) and not(invariant))

  // fraktor-added: negative control, a shared-payload error for a value of its own breaks the invariant.
  run bugOwnValueIsSharedTest = init
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: Nobody }, SharedPayloadError))
    .expect(not(aValueArrivesWhenNobodyElseHoldsIt) and not(onlyAHeldValueIsShared) and not(invariant))

  // fraktor-added: negative control, a held value that arrives breaks the invariant.
  run bugHeldValueArrivesTest = init
    .then(ask).then(endsWith({ form: InMessage, content: RightValue, holder: HoldsValue }, GotValue))
    .expect(not(aValueArrivesWhenNobodyElseHoldsIt) and not(onlyAHeldValueIsShared) and not(invariant))
}
