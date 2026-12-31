// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Who hands the messages of a top-level actor to its dispatcher while its guardian starts it.
//
// `system.actorOf` returns an actor that its guardian starts later. The guardian first gives the dispatcher the run
// that creates the actor. Only when the dispatcher has taken that run does the guardian send on what has waited, one
// message after the other, and it holds a lock meanwhile. Whoever sends before that leaves the message with the
// guardian. Whoever sends meanwhile waits for the lock and then hands the message to the dispatcher itself (#3969).
//
// The same holds for a pool, whose routees start before its head does. What waits is routed behind that, and an actor
// of the pool sends "itself" a message by way of the pool.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-137
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:80-84
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-128
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/PriorityDispatcherSpec.scala:71-74
// Differences: none.
//
// The dispatcher runs each task on the thread that hands it over, before `execute` returns. The guardian stops
// behind each `execute` until the next step. So every state is one that a sender can meet.
//
// Left out: a sender that waits longer than `pekko.actor.unstarted-push-timeout`, whose message becomes a dead
// letter, system messages, and a dispatcher that refuses a task (`rejected_actor_start_contract.qnt`).
module attached_start_order_contract {
  // fraktor-added: bound of the messages that the senders of one run of the model send.
  pure val MAX_SENDS = 4

  // `Creating`: the constructor runs. `Created`: the first run is over. `HandingOn`: the guardian sends on what has
  // waited. `Started`: the started cell has taken the place of the `UnstartedCell`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-137
  type Phase = Creating | Created | HandingOn | Started

  // The actor sends itself a `Plain` message when it handles an `Echo`.
  // fraktor-added: the two messages of the model.
  type Msg = Plain | Echo

  // How many messages the actor has handled, how many tasks the guardian and the senders have given the dispatcher,
  // and whether a sender waits. The run that creates the actor does not count.
  // fraktor-added: what a user can see.
  type Seen = { handled: int, byGuardian: int, bySender: int, waits: bool }

  // `kept` is the queue of the `UnstartedCell`, and `held` has the message of a sender that waits for its lock.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:209-222
  type State = { phase: Phase, kept: List[Msg], held: List[Msg], sent: int, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:97-105
  pure val initial: State = {
    phase: Creating,
    kept: [],
    held: [],
    sent: 0,
    seen: { handled: 0, byGuardian: 0, bySender: 0, waits: false },
  }

  // What an actor that has started handles in the run for `msg`. Its own message comes in the same run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-295
  pure def handledFor(msg: Msg): int = if (msg == Echo) 2 else 1

  // A sender that calls the dispatcher itself. Its task has run when the call returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:80-84
  pure def dispatchedBySender(s: State, msg: Msg): State = {
    ...s,
    held: [],
    seen: { ...s.seen, handled: s.seen.handled + handledFor(msg), bySender: s.seen.bySender + 1, waits: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  pure def sentIn(s: State, msg: Msg): State = {
    pure val counted = { ...s, sent: s.sent + 1 }
    match s.phase {
      | Creating => { ...counted, kept: s.kept.append(msg) }
      | Created => { ...counted, kept: s.kept.append(msg) }
      | HandingOn => { ...counted, held: [msg], seen: { ...s.seen, waits: true } }
      | Started => dispatchedBySender(counted, msg)
    }
  }

  // The guardian sends the next message on. What the actor sends itself meanwhile is on its own thread, so it enters
  // the lock and waits behind the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  pure def handedOn(s: State): State = {
    pure val rest = s.kept.tail()
    {
      ...s,
      phase: HandingOn,
      kept: if (s.kept.head() == Echo) rest.append(Plain) else rest,
      seen: { ...s.seen, handled: s.seen.handled + 1, byGuardian: s.seen.byGuardian + 1 },
    }
  }

  // The started cell takes over, and the lock is free for the sender that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:247-249
  pure def takenOver(s: State): State = {
    pure val started = { ...s, phase: Started }
    if (s.held == []) started else dispatchedBySender(started, s.held.head())
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:718-719
  action init: bool = state' = initial

  // fraktor-added: a sender sends one message, unless another one still waits.
  action send(msg: Msg): bool = all {
    state.sent < MAX_SENDS,
    state.held == [],
    state' = sentIn(state, msg),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  action sendPlain: bool = send(Plain)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  action sendEcho: bool = send(Echo)

  // The first run ends. The cell has none of the messages that wait, so the run handles none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  action endFirstRun: bool = all {
    state.phase == Creating,
    state' = { ...state, phase: Created },
  }

  // `execute` returns to the guardian.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  action guardianGoesOn: bool = all {
    state.phase == Created or state.phase == HandingOn,
    state' = if (state.kept == []) takenOver(state) else handedOn(state),
  }

  // fraktor-added: the end of a run of the model, when nothing is left to do.
  action rest: bool = all {
    state.phase == Started,
    state.sent == MAX_SENDS,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { sendPlain, sendEcho, endFirstRun, guardianGoesOn, rest }

  // The guardian has not started to send on what waits, and the actor has some of it already.
  // fraktor-added: negative control, a first run that handles what has waited (#3969).
  action mutantFirstRunTakesKept: bool = all {
    state.phase == Creating,
    state.kept == [Plain],
    state' = { ...state, phase: Created, kept: [], seen: { ...state.seen, handled: 1 } },
  }

  // fraktor-added: next-state relation with `mutantFirstRunTakesKept`.
  action mutantFirstRunTakesKeptStep: bool = any { step, mutantFirstRunTakesKept }

  // fraktor-added: negative control, a sender that leaves its message with a guardian that is sending on (#3969).
  action mutantSenderDoesNotWait: bool = all {
    state.phase == HandingOn,
    state.sent < MAX_SENDS,
    state.held == [],
    state' = { ...state, kept: state.kept.append(Plain), sent: state.sent + 1 },
  }

  // fraktor-added: next-state relation with `mutantSenderDoesNotWait`.
  action mutantSenderDoesNotWaitStep: bool = any { step, mutantSenderDoesNotWait }

  // fraktor-added: negative control, a guardian that gives the actor everything with one task.
  action mutantOneTaskForAll: bool = all {
    state.phase == Created,
    state.kept == [Plain, Plain],
    state' = { ...state, phase: HandingOn, kept: [], seen: { ...state.seen, handled: 2, byGuardian: 1 } },
  }

  // fraktor-added: next-state relation with `mutantOneTaskForAll`.
  action mutantOneTaskForAllStep: bool = any { step, mutantOneTaskForAll }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  val nothingIsHandledBeforeTheStart: bool =
    (state.phase == Creating or state.phase == Created) implies (state.seen.handled == 0 and state.seen.byGuardian == 0)

  // Each message that waited has a task of its own, and no sender gives the dispatcher one before the start is over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  val oneTaskForEachKept: bool = state.phase != Started implies {
    and { state.seen.handled == state.seen.byGuardian, state.seen.bySender == 0 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  val sendersWaitOnlyForTheLock: bool = and {
    state.seen.waits == (state.held != []),
    state.seen.waits implies state.phase == HandingOn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  val nothingIsLeftBehind: bool = state.phase == Started implies state.kept == []

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    nothingIsHandledBeforeTheStart,
    oneTaskForEachKept,
    sendersWaitOnlyForTheLock,
    nothingIsLeftBehind,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-290
  run lateSenderHandsItsMessageOverTest = init
    .then(sendPlain)
    .then(endFirstRun).expect(state.seen.handled == 0 and invariant)
    .then(guardianGoesOn).expect(state.seen == { handled: 1, byGuardian: 1, bySender: 0, waits: false } and invariant)
    .then(sendPlain).expect(state.seen == { handled: 1, byGuardian: 1, bySender: 0, waits: true } and invariant)
    .then(guardianGoesOn).expect(state.seen == { handled: 2, byGuardian: 1, bySender: 1, waits: false } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run echoOfAKeptMessageWaitsBehindTheOthersTest = init
    .then(sendEcho).then(sendPlain).then(endFirstRun)
    .then(guardianGoesOn).expect(state.kept == [Plain, Plain] and state.seen.handled == 1 and invariant)
    .then(guardianGoesOn).then(guardianGoesOn).then(guardianGoesOn)
    .expect(state.phase == Started and state.seen.handled == 3 and state.seen.byGuardian == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-275
  run senderBehindTheStartHandsItsMessageOverTest = init
    .then(endFirstRun).then(guardianGoesOn).then(sendEcho)
    .expect(state.seen == { handled: 2, byGuardian: 0, bySender: 1, waits: false } and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest = init
    .then(sendPlain).then(mutantFirstRunTakesKept).expect(not(nothingIsHandledBeforeTheStart))
    .then(init).then(sendPlain).then(sendPlain).then(endFirstRun)
    .then(mutantOneTaskForAll).expect(not(oneTaskForEachKept))
    .then(init).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(mutantSenderDoesNotWait).expect(state.seen.waits != sentIn({ ...state, sent: 1 }, Plain).seen.waits)
}
