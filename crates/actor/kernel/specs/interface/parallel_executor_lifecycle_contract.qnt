// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The end of a system whose actors run in parallel, as its users see it (#1224, #2209).
//
// Two actors handle messages at the same time, each of them one message at a time. Somebody asks the
// system to end, or a failure that nobody may catch does. The system lets every actor return from
// `receive` first. Then it runs the termination callbacks, one after another and the last one first, and
// completes `whenTerminated` once all of them have returned. From the first callback on, it refuses to take
// another one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-294
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-289, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
// Differences: none.
//
// `pekko.jvm-exit-on-fatal-error` is off, and the system has no other termination callback. A step lets
// the system do all that it can do.
//
// Left out: a message that comes once the system has been asked to end, because the actor may have stopped
// by then or not. In which order the actors stop and when the termination hooks are told is in
// `system_termination_contract.qnt`.
module parallel_executor_lifecycle_rules {
  // The callbacks have the numbers 1, 2 and so on, in the order in which they were registered.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-289
  type Contract = {
    // The actors that are inside `receive`.
    inside: Set[str],
    // How often an actor got a message while it was inside `receive`.
    overlaps: int,
    // How many callbacks the system took.
    registered: int,
    // The callbacks that have begun, in this order, and how many of them have returned.
    ran: List[int],
    returned: int,
    // How many callbacks the system refused.
    refused: int,
    // Whether `whenTerminated` has completed.
    ended: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:254-256
  pure val initial: Contract =
    { inside: Set(), overlaps: 0, registered: 0, ran: [], returned: 0, refused: 0, ended: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330
  pure def entered(c: Contract, actor: str): Contract = {
    ...c,
    inside: c.inside.union(Set(actor)),
    overlaps: if (c.inside.contains(actor)) c.overlaps + 1 else c.overlaps,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330
  pure def left(c: Contract, actor: str): Contract = { ...c, inside: c.inside.exclude(Set(actor)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351-1358
  pure def registeredOne(c: Contract): Contract = { ...c, registered: c.registered + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-273
  pure def refusedOne(c: Contract): Contract = { ...c, refused: c.refused + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-235
  pure def callbackBegan(c: Contract, callback: int): Contract = { ...c, ran: c.ran.append(callback) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250
  pure def callbackReturned(c: Contract): Contract = { ...c, returned: c.returned + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:253-264
  pure def completed(c: Contract): Contract = { ...c, ended: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1352-1353
  pure def isClosed(c: Contract): bool = c.ran.length() > 0 or c.ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-289
  pure def contractHolds(c: Contract): bool = and {
    // An actor handles one message at a time.
    c.overlaps == 0,
    // The end waits for every actor that is inside `receive`.
    isClosed(c) implies c.inside == Set(),
    // The callbacks run in the reverse of their order, and one that comes too late does not count.
    c.ran.indices().forall(i => c.ran[i] == c.registered - i),
    // One callback begins when the one before it has returned.
    c.returned <= c.ran.length() and c.ran.length() <= c.returned + 1,
    // `whenTerminated` completes after the last of them.
    c.ended implies c.returned == c.registered,
    // The system refuses a callback only once it runs them.
    c.refused > 0 implies isClosed(c),
  }
}

module parallel_executor_lifecycle_contract {
  import parallel_executor_lifecycle_rules as contract

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
  pure val ACTORS: Set[str] = Set("left", "right")

  // fraktor-added: bound of the callbacks, taken or refused, in one walk.
  pure val MAX_CALLBACKS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1133
  type State = {
    // Whether the system has been asked to end.
    asked: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:254-256
  pure val initial: State = { asked: false, seen: contract::initial }

  // What the system does by itself once it has been asked to end and nothing holds it up. It runs the next
  // callback, or completes `whenTerminated`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364
  pure def movedOn(s: State): State = {
    val seen = s.seen
    val isHeldUp = seen.inside != Set() or seen.ran.length() > seen.returned
    if (not(s.asked) or isHeldUp or seen.ended) s
    else if (seen.returned < seen.registered)
      { ...s, seen: contract::callbackBegan(seen, seen.registered - seen.returned) }
    else { ...s, seen: contract::completed(seen) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:254-256
  action init: bool = state' = initial

  // An actor gets a message, and stays inside `receive`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
  action begin(actor: str): bool = all {
    not(state.asked),
    not(state.seen.inside.contains(actor)),
    state' = { ...state, seen: contract::entered(state.seen, actor) },
  }

  // The actor returns from `receive`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:277-294
  action finish(actor: str): bool = all {
    state.seen.inside.contains(actor),
    state' = movedOn({ ...state, seen: contract::left(state.seen, actor) }),
  }

  // The actor leaves `receive` with a failure that nobody may catch. Its thread asks the system to end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  action failFatally(actor: str): bool = all {
    state.seen.inside.contains(actor),
    state' = movedOn({ asked: true, seen: contract::left(state.seen, actor) }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  action terminate: bool = all {
    not(state.asked),
    state' = movedOn({ ...state, asked: true }),
  }

  // Somebody registers a callback.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-289
  action register: bool = all {
    state.seen.registered + state.seen.refused < MAX_CALLBACKS,
    state' = {
      ...state,
      seen: if (contract::isClosed(state.seen)) contract::refusedOne(state.seen)
            else contract::registeredOne(state.seen),
    },
  }

  // The callback that runs returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250
  action returnCallback: bool = all {
    state.seen.ran.length() > state.seen.returned,
    state' = movedOn({ ...state, seen: contract::callbackReturned(state.seen) }),
  }

  // Time passes. A system that has been asked to end does not move while something holds it up, nor later.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250
  action rest: bool = all {
    state.asked,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet actor = ACTORS.oneOf()
    any { begin(actor), finish(actor), failFatally(actor), terminate, register, returnCallback, rest }
  }

  // fraktor-added: negative control, an actor that waits until the other one has returned.
  action mutantBeginWaits(actor: str): bool = all {
    not(state.asked),
    state.seen.inside != Set(),
    not(state.seen.inside.contains(actor)),
    state' = state,
  }

  // fraktor-added: next-state relation with `mutantBeginWaits`.
  action mutantBeginWaitsStep: bool = {
    nondet actorOfMutant = ACTORS.oneOf()
    any { step, mutantBeginWaits(actorOfMutant) }
  }

  // fraktor-added: negative control, a system that ends while an actor is inside `receive`.
  action mutantEndForgetsActor: bool = all {
    not(state.asked),
    state.seen.inside != Set(),
    val seen = movedOn({ asked: true, seen: { ...state.seen, inside: Set() } }).seen
    state' = { asked: true, seen: { ...seen, inside: state.seen.inside } },
  }

  // fraktor-added: next-state relation with `mutantEndForgetsActor`.
  action mutantEndForgetsActorStep: bool = any { step, mutantEndForgetsActor }

  // fraktor-added: negative control, a system that completes `whenTerminated` before its callbacks.
  action mutantEndBeforeCallbacks: bool = all {
    not(state.asked),
    state.seen.inside == Set(),
    state.seen.registered > 0,
    state' = { asked: true, seen: contract::completed(movedOn({ ...state, asked: true }).seen) },
  }

  // fraktor-added: next-state relation with `mutantEndBeforeCallbacks`.
  action mutantEndBeforeCallbacksStep: bool = any { step, mutantEndBeforeCallbacks }

  // fraktor-added: negative control, callbacks that run in the order in which they were registered.
  action mutantFirstCallbackFirst: bool = all {
    not(state.asked),
    state.seen.inside == Set(),
    state.seen.registered > 1,
    state' = { asked: true, seen: contract::callbackBegan(state.seen, 1) },
  }

  // fraktor-added: next-state relation with `mutantFirstCallbackFirst`.
  action mutantFirstCallbackFirstStep: bool = any { step, mutantFirstCallbackFirst }

  // fraktor-added: negative control, a callback that the system takes while it runs them or later.
  action mutantLateCallbackAccepted: bool = all {
    contract::isClosed(state.seen),
    state.seen.registered < MAX_CALLBACKS and state.seen.refused == 0,
    state' = { ...state, seen: contract::registeredOne(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantLateCallbackAccepted`.
  action mutantLateCallbackAcceptedStep: bool = any { step, mutantLateCallbackAccepted }

  // fraktor-added: negative control, a system that goes on after a failure that nobody may catch.
  action mutantFatalFailureEndsNothing(actor: str): bool = all {
    not(state.asked),
    state.seen.inside == Set(actor),
    state' = { ...state, seen: contract::left(state.seen, actor) },
  }

  // fraktor-added: next-state relation with `mutantFatalFailureEndsNothing`.
  action mutantFatalFailureEndsNothingStep: bool = {
    nondet actorOfMutant = ACTORS.oneOf()
    any { step, mutantFatalFailureEndsNothing(actorOfMutant) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  val endsOnlyWhenAsked: bool = contract::isClosed(state.seen) implies state.asked

  // The end waits for the actors and for the callbacks, and for nothing else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364
  val endsOnceNothingHoldsItUp: bool = state == movedOn(state)

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { contract::contractHolds(state.seen), endsOnlyWhenAsked, endsOnceNothingHoldsItUp }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
  run actorsRunInParallelTest = init
    .then(begin("left"))
    .then(begin("right")).expect(state.seen.inside == ACTORS and invariant)
    .then(finish("left")).expect(state.seen.inside == Set("right") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-235
  run callbacksRunInReverseTest = init
    .then(register)
    .then(register)
    .then(terminate).expect(state.seen.ran == [2] and not(state.seen.ended) and invariant)
    .then(returnCallback).expect(state.seen.ran == [2, 1] and not(state.seen.ended) and invariant)
    .then(returnCallback).expect(state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
  run endWaitsForEveryActorTest = init
    .then(register)
    .then(begin("left"))
    .then(begin("right"))
    .then(terminate).expect(not(contract::isClosed(state.seen)) and invariant)
    .then(finish("right")).expect(not(contract::isClosed(state.seen)) and invariant)
    .then(finish("left")).expect(state.seen.ran == [1] and invariant)
    .then(returnCallback).expect(state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-289
  run lateCallbackIsRefusedTest = init
    .then(register)
    .then(begin("left"))
    .then(terminate)
    .then(register).expect(state.seen.registered == 2 and invariant)
    .then(finish("left"))
    .then(register).expect(state.seen.registered == 2 and state.seen.refused == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  run fatalFailureEndsTheSystemTest = init
    .then(register)
    .then(begin("left"))
    .then(begin("right"))
    .then(failFatally("left")).expect(state.asked and not(contract::isClosed(state.seen)) and invariant)
    .then(finish("right")).expect(state.seen.ran == [1] and invariant)
    .then(returnCallback).expect(state.seen.ended and invariant)

  // fraktor-added: each negative control breaks a rule, or parts from the step that it stands for.
  run mutantsPartFromTheRulesTest = init
    .then(begin("left"))
    .then(mutantBeginWaits("right")).expect(state.seen.inside != ACTORS)
    .then(mutantEndForgetsActor).expect(not(contract::contractHolds(state.seen)))
    .then(init)
    .then(register)
    .then(mutantEndBeforeCallbacks).expect(not(contract::contractHolds(state.seen)))
    .then(init)
    .then(register)
    .then(register)
    .then(mutantFirstCallbackFirst).expect(not(contract::contractHolds(state.seen)))
    .then(init)
    .then(register)
    .then(terminate)
    .then(mutantLateCallbackAccepted).expect(not(contract::contractHolds(state.seen)))
    .then(init)
    .then(begin("left"))
    .then(mutantFatalFailureEndsNothing("left")).expect(not(state.asked))
}
