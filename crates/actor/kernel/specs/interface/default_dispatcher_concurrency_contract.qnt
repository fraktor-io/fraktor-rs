// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The actors of the default dispatcher run at the same time without any setting (#3601).
//
// The dispatcher has at least eight threads (`parallelism-min`). So up to eight actors are
// inside `receive` together, also while none of them returns. One actor handles one message
// at a time.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/resources/reference.conf:388-400, actor/src/main/resources/reference.conf:476-486, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-624
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
// Differences: none.
module default_dispatcher_concurrency_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:477-478
  pure val ACTORS = 1.to(8)

  // fraktor-added: bound of the messages in one run of the model.
  pure val MAX_MESSAGES = 12

  // The counters are `msgsReceived` and `msgsProcessed` of an actor there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:113-125
  type State = {
    received: int -> int,
    processed: int -> int,
    inside: Set[int],
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:565
  pure val initial: State = {
    received: ACTORS.mapBy(_ => 0),
    processed: ACTORS.mapBy(_ => 0),
    inside: Set(),
  }

  // fraktor-added: the messages of all actors.
  pure def messages(counts: int -> int): int = ACTORS.fold(0, (sum, actor) => sum + counts.get(actor))

  // An actor that gets its first message is inside `receive`, whoever else is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:569-573
  pure def sent(s: State, actor: int): State =
    { ...s, received: s.received.setBy(actor, n => n + 1), inside: s.inside.union(Set(actor)) }

  // An actor with another message is inside `receive` again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:322-325
  pure def returned(s: State, actor: int): State = {
    val processed = s.processed.setBy(actor, n => n + 1)
    { ...s, processed: processed,
      inside: if (s.received.get(actor) > processed.get(actor)) s.inside else s.inside.exclude(Set(actor)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:563-567
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:569-573
  action send: bool = {
    nondet actor = ACTORS.oneOf()
    all { messages(state.received) < MAX_MESSAGES, state' = sent(state, actor) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:575
  action finish: bool = {
    nondet actor = ACTORS.oneOf()
    all { state.inside.contains(actor), state' = returned(state, actor) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send, finish }

  // fraktor-added: a chosen actor gets a message, for a test.
  action sendTo(actor: int): bool = state' = sent(state, actor)

  // fraktor-added: a chosen actor returns, for a test.
  action finishOf(actor: int): bool = state' = returned(state, actor)

  // fraktor-added: negative control, an actor that waits until the other ones have returned.
  action mutantSendWaits: bool = {
    nondet actor = ACTORS.oneOf()
    all {
      messages(state.received) < MAX_MESSAGES,
      state.inside != Set(),
      not(state.inside.contains(actor)),
      state' = { ...state, received: state.received.setBy(actor, n => n + 1) },
    }
  }

  // fraktor-added: walks in which an actor may wait for the other ones.
  action mutantStepSendWaits: bool = any { step, mutantSendWaits }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:572-573
  val eachActorWithAMessageIsInside: bool = ACTORS.forall(actor =>
    state.inside.contains(actor) iff state.received.get(actor) > state.processed.get(actor))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:583-584
  val nothingIsProcessedTwice: bool = ACTORS.forall(actor =>
    0 <= state.processed.get(actor) and state.processed.get(actor) <= state.received.get(actor))

  // fraktor-added: everything that `quint verify` checks.
  val invariant: bool = eachActorWithAMessageIsInside and nothingIsProcessedTwice

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
  run processMessagesInParallelTest = init
    .then(sendTo(1)).then(sendTo(2)).expect(state.inside == Set(1, 2) and invariant)
    .then(finishOf(2)).expect(state.inside == Set(1) and state.processed.get(2) == 1 and invariant)
    .then(finishOf(1)).expect(state.inside == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:477-478
  run eightActorsAreInsideTogetherTest = 8.reps(i => if (i == 0) init.then(sendTo(1)) else sendTo(i + 1))
    .expect(state.inside == ACTORS and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330
  run processMessagesOneAtATimeTest = init
    .then(sendTo(1)).then(sendTo(1)).expect(state.inside == Set(1) and state.processed.get(1) == 0 and invariant)
    .then(finishOf(1)).expect(state.inside == Set(1) and state.processed.get(1) == 1 and invariant)
    .then(finishOf(1)).expect(state.inside == Set() and state.processed.get(1) == 2 and invariant)

  // fraktor-added: the second actor waits for the first one.
  run mutantSendWaitsTest = init.then(sendTo(1)).then(mutantSendWaits).expect(not(eachActorWithAMessageIsInside))
}
