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
// The wait for a message has a limit, `pekko.actor.unstarted-push-timeout`. When it runs out, the sender publishes a
// warning on the event stream, and then the message goes to the dead letters (#4036). It is on no queue then, and its
// sender asks for no run. A system message must not be lost, so its sender waits without a limit. The guardian sends
// on the system messages that have waited ahead of the others.
//
// The same holds for a router. A pool starts its routees before its head, and a group only looks for its own. What has
// waited, also from before the guardian turns to the router, is routed behind the start of the head, on the thread of
// the guardian (#4034). The head gets none of it. A routee sends "itself" a message by way of the router.
//
// The guardian turns to the next message only when the dispatcher has taken the one before. So each message has a task
// of its own (#4033), and a mailbox with room for one message takes as many as have waited (#4035).
//
// The queue of an actor may throw for a message. The cell of the actor catches that, whoever sends, and publishes an
// error on the event stream. That message is gone, with no task and no dead letter, and the guardian turns to the next.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:97-105
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-137
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:80-84
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:581-595
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-128
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/PriorityDispatcherSpec.scala:71-74
// Differences: none.
//
// The dispatcher runs each task on the thread that hands it over, before `execute` returns. The guardian stops
// behind each `execute` until the next step. So every state is one that a sender can meet.
//
// The head of a router takes the system messages, on a dispatcher whose threads are its own. So they ask for no task of
// the dispatcher above, and the guardian does not stop behind them. The first run of the model is the one of the first
// routee of a pool, and the one of the head of a group, whose routee runs already. An actor alone takes them on the
// dispatcher above. A task in which it handles nothing but system messages does not count, and the guardian does not
// stop behind it. A message for which the queue throws has no task, so the guardian does not stop behind it either.
//
// The limit is either longer than the guardian takes, or so short that it runs out while the guardian sends on.
//
// Left out: the `Warning` for a queue that refuses a message (`RepointableActorRef.scala:273-279`), since the queue is
// a `LinkedList` (`:218`), which takes each one, and a dispatcher that refuses a task
// (`rejected_actor_start_contract.qnt`).
module attached_start_order_contract {
  // fraktor-added: bound of the messages that the senders of one run of the model send.
  pure val MAX_SENDS = 4

  // Whom the senders send to: a router with one routee, which is a pool or a group, an actor alone, or an actor alone
  // whose mailbox has room for one message and lets nobody wait for more. The rules are the same for all of them. The
  // mailbox of `Alone` is one of the user, and its queue throws for each `Unqueueable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:718-719
  type Target = Router | Alone | AloneWithRoomForOne

  // `Waiting`: the guardian has not turned to the actor. `Creating`: the constructor runs. `Created`: the first run is
  // over. `HandingOn`: the guardian sends on what has waited. `Started`: the started cell has taken the place of the
  // `UnstartedCell`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-137
  type Phase = Waiting | Creating | Created | HandingOn | Started

  // The actor sends itself a `Plain` message when it handles an `Echo`. `System` is a system message.
  // fraktor-added: the four messages of the model.
  type Msg = Plain | Echo | Unqueueable | System

  // How many messages the actor has handled, how many tasks the guardian and the senders have given the dispatcher,
  // whether a sender waits, how many system messages are handled, and how many messages are dead letters. `warned` is
  // how many warnings about a dropped message have come, each no later than its dead letter. `swallowed` is how many
  // errors tell of a queue that has thrown. The run that creates the actor does not count.
  // fraktor-added: what a user can see.
  type Seen = {
    handled: int,
    byGuardian: int,
    bySender: int,
    waits: bool,
    system: int,
    dead: int,
    warned: int,
    swallowed: int,
  }

  // `kept` is the queue of the `UnstartedCell`, `keptSystem` is the length of its `sysmsgQueue`, and `held` has the
  // message of a sender that waits for its lock. `isShort` says whether the limit of that wait runs out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:209-222
  type State = {
    target: Target,
    isShort: bool,
    phase: Phase,
    kept: List[Msg],
    keptSystem: int,
    held: List[Msg],
    sent: int,
    systemSent: int,
    seen: Seen,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: what a user can see while no system message, no dead letter and no error is there.
  pure def seenOf(handled: int, byGuardian: int, bySender: int, waits: bool): Seen = {
    handled: handled,
    byGuardian: byGuardian,
    bySender: bySender,
    waits: waits,
    system: 0,
    dead: 0,
    warned: 0,
    swallowed: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:97-105
  pure def initial(target: Target, isShort: bool): State = {
    target: target,
    isShort: isShort,
    phase: Waiting,
    kept: [],
    keptSystem: 0,
    held: [],
    sent: 0,
    systemSent: 0,
    seen: seenOf(0, 0, 0, false),
  }

  // What an actor that has started handles in the run for `msg`. Its own message comes in the same run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-295
  pure def handledFor(msg: Msg): int = if (msg == Echo) 2 else 1

  // The queue has thrown for `count` messages. Each ends with an error and nothing else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def swallowed(s: State, count: int): State =
    { ...s, seen: { ...s.seen, swallowed: s.seen.swallowed + count } }

  // A sender that calls the dispatcher itself. Its task has run when the call returns. The queue may throw instead.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:80-84
  pure def dispatchedBySender(s: State, msg: Msg): State = {
    pure val free = { ...s, held: [], seen: { ...s.seen, waits: false } }
    if (msg == Unqueueable) {
      swallowed(free, 1)
    } else {
      { ...free, seen: { ...free.seen, handled: s.seen.handled + handledFor(msg), bySender: s.seen.bySender + 1 } }
    }
  }

  // The limit has run out. A warning says so, and the message is nowhere but in the dead letters.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  pure def givenUp(s: State): State =
    { ...s, seen: { ...s.seen, dead: s.seen.dead + 1, warned: s.seen.warned + 1 } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  pure def sentIn(s: State, msg: Msg): State = {
    pure val counted = { ...s, sent: s.sent + 1 }
    match s.phase {
      | Waiting => { ...counted, kept: s.kept.append(msg) }
      | Creating => { ...counted, kept: s.kept.append(msg) }
      | Created => { ...counted, kept: s.kept.append(msg) }
      | HandingOn => if (s.isShort) givenUp(counted) else { ...counted, held: [msg], seen: { ...s.seen, waits: true } }
      | Started => dispatchedBySender(counted, msg)
    }
  }

  // The cell that has started takes `count` system messages.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:94-98
  pure def systemHandled(s: State, count: int): State = { ...s, seen: { ...s.seen, system: s.seen.system + count } }

  // The wait for the lock has no limit here.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
  pure def systemSentIn(s: State): State = {
    pure val counted = { ...s, sent: s.sent + 1, systemSent: s.systemSent + 1 }
    match s.phase {
      | Waiting => { ...counted, keptSystem: s.keptSystem + 1 }
      | Creating => { ...counted, keptSystem: s.keptSystem + 1 }
      | Created => { ...counted, keptSystem: s.keptSystem + 1 }
      | HandingOn => { ...counted, held: [System], seen: { ...s.seen, waits: true } }
      | Started => systemHandled(counted, 1)
    }
  }

  // The guardian empties the `sysmsgQueue` before it turns to the next message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:227-240
  pure def systemMessagesHandedOn(s: State): State = { ...systemHandled(s, s.keptSystem), keptSystem: 0 }

  // How many messages at the head of `kept` the queue throws for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  pure def thrownFor(kept: List[Msg]): int =
    kept.foldl({ count: 0, goesOn: true }, (seen, msg) =>
      if (seen.goesOn and msg == Unqueueable) { ...seen, count: seen.count + 1 } else { ...seen, goesOn: false }
    ).count

  // The guardian goes on behind each message for which the queue throws, up to one that has a task.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  pure def behindTheThrows(s: State): State = {
    pure val count = thrownFor(s.kept)
    { ...swallowed(s, count), kept: s.kept.slice(count, s.kept.length()) }
  }

  // The guardian sends the next message on. What the actor sends itself meanwhile is on its own thread, so it enters
  // the lock and waits behind the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  pure def handedOn(s: State): State = {
    pure val rest = s.kept.tail()
    pure val emptied = systemMessagesHandedOn(s)
    {
      ...emptied,
      phase: HandingOn,
      kept: if (s.kept.head() == Echo) rest.append(Plain) else rest,
      seen: { ...emptied.seen, handled: s.seen.handled + 1, byGuardian: s.seen.byGuardian + 1 },
    }
  }

  // The started cell takes over, and the lock is free for the sender that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:247-249
  pure def takenOver(s: State): State = {
    pure val started = { ...systemMessagesHandedOn(s), phase: Started }
    if (s.held == []) {
      started
    } else if (s.held.head() == System) {
      pure val handled = systemHandled(started, 1)
      { ...handled, held: [], seen: { ...handled.seen, waits: false } }
    } else {
      dispatchedBySender(started, s.held.head())
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:718-719
  action initFor(target: Target, isShort: bool): bool = state' = initial(target, isShort)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:718-719
  action initWith(isShort: bool): bool = initFor(Router, isShort)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:222
  action init: bool = {
    nondet target = oneOf(Set(Router, Alone, AloneWithRoomForOne))
    nondet isShort = oneOf(Set(false, true))
    initFor(target, isShort)
  }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  action sendUnqueueable: bool = all {
    state.target == Alone,
    send(Unqueueable),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
  action sendSystem: bool = all {
    state.sent < MAX_SENDS,
    state.held == [],
    state' = systemSentIn(state),
  }

  // The guardian takes the `Supervise` of the actor and gives its dispatcher the first run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-131
  action beginStart: bool = all {
    state.phase == Waiting,
    state' = { ...state, phase: Creating },
  }

  // The first run ends. The cell has none of the messages that wait, so the run handles none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  action endFirstRun: bool = all {
    state.phase == Creating,
    state' = { ...state, phase: Created },
  }

  // `execute` returns to the guardian.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  action guardianGoesOn: bool = {
    val beyond = behindTheThrows(state)
    all {
      state.phase == Created or state.phase == HandingOn,
      state' = if (beyond.kept == []) takenOver(beyond) else handedOn(beyond),
    }
  }

  // fraktor-added: the end of a run of the model, when nothing is left to do.
  action rest: bool = all {
    state.phase == Started,
    state.sent == MAX_SENDS,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    sendPlain,
    sendEcho,
    sendUnqueueable,
    sendSystem,
    beginStart,
    endFirstRun,
    guardianGoesOn,
    rest,
  }

  // What came before the guardian turned to the router lies in the mailbox of the head, whose thread routes it.
  // fraktor-added: negative control, a guardian that does not route what it finds at the router (#4034).
  action mutantHeadRoutesKept: bool = all {
    state.phase == Created,
    state.target == Router,
    state.kept == [Plain],
    state' = { ...takenOver({ ...state, kept: [] }), seen: { ...systemMessagesHandedOn(state).seen, handled: 1 } },
  }

  // fraktor-added: next-state relation with `mutantHeadRoutesKept`.
  action mutantHeadRoutesKeptStep: bool = any { step, mutantHeadRoutesKept }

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
    not(state.isShort),
    state.sent < MAX_SENDS,
    state.held == [],
    state' = { ...state, kept: state.kept.append(Plain), sent: state.sent + 1 },
  }

  // fraktor-added: next-state relation with `mutantSenderDoesNotWait`.
  action mutantSenderDoesNotWaitStep: bool = any { step, mutantSenderDoesNotWait }

  // fraktor-added: negative control, a sender that asks for its run although its limit has run out (#3969).
  action mutantLateSenderDispatches: bool = all {
    state.phase == HandingOn,
    state.isShort,
    state.held == [],
    { ...state.seen, system: 0 } == seenOf(1, 1, 0, false),
    state.sent < MAX_SENDS,
    state' = dispatchedBySender({ ...state, sent: state.sent + 1 }, Plain),
  }

  // fraktor-added: next-state relation with `mutantLateSenderDispatches`.
  action mutantLateSenderDispatchesStep: bool = any { step, mutantLateSenderDispatches }

  // fraktor-added: negative control, a sender whose message goes to the dead letters without a warning (#4036).
  action mutantGivesUpInSilence: bool = all {
    state.phase == HandingOn,
    state.isShort,
    state.held == [],
    { ...state.seen, system: 0 } == seenOf(1, 1, 0, false),
    state.sent < MAX_SENDS,
    state' = { ...state, sent: state.sent + 1, seen: { ...state.seen, dead: 1 } },
  }

  // fraktor-added: next-state relation with `mutantGivesUpInSilence`.
  action mutantGivesUpInSilenceStep: bool = any { step, mutantGivesUpInSilence }

  // fraktor-added: negative control, a system message that does not wait for the guardian (#3969).
  action mutantSystemMessageDoesNotWait: bool = all {
    state.phase == HandingOn,
    state.seen.system == 0,
    state.sent < MAX_SENDS,
    state.held == [],
    state' = systemHandled({ ...state, sent: state.sent + 1, systemSent: state.systemSent + 1 }, 1),
  }

  // fraktor-added: next-state relation with `mutantSystemMessageDoesNotWait`.
  action mutantSystemMessageDoesNotWaitStep: bool = any { step, mutantSystemMessageDoesNotWait }

  // fraktor-added: negative control, a guardian that gives the actor everything with one task.
  action mutantOneTaskForAll: bool = all {
    state.phase == Created,
    state.kept == [Plain, Plain],
    state' = {
      ...systemMessagesHandedOn(state),
      phase: HandingOn,
      kept: [],
      seen: { ...systemMessagesHandedOn(state).seen, handled: 2, byGuardian: 1 },
    },
  }

  // fraktor-added: next-state relation with `mutantOneTaskForAll`.
  action mutantOneTaskForAllStep: bool = any { step, mutantOneTaskForAll }

  // fraktor-added: negative control, a guardian that puts everything in the mailbox ahead of the first task. The second
  // message finds no room, and no limit has run out that a warning would tell of (#4035).
  action mutantPutsAllAhead: bool = all {
    state.phase == Created,
    state.target == AloneWithRoomForOne,
    state.kept == [Plain, Plain],
    state' = { ...handedOn(state), kept: [], seen: { ...handedOn(state).seen, dead: 1 } },
  }

  // fraktor-added: next-state relation with `mutantPutsAllAhead`.
  action mutantPutsAllAheadStep: bool = any { step, mutantPutsAllAhead }

  // fraktor-added: negative control, a guardian that stops at a message for which the queue throws, and leaves the next
  // one to the dead letters.
  action mutantStopsAtAThrow: bool = all {
    state.phase == Created,
    state.kept == [Unqueueable, Plain],
    state' = {
      ...takenOver({ ...state, kept: [] }),
      seen: { ...systemMessagesHandedOn(state).seen, swallowed: 1, dead: 1 },
    },
  }

  // fraktor-added: next-state relation with `mutantStopsAtAThrow`.
  action mutantStopsAtAThrowStep: bool = any { step, mutantStopsAtAThrow }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  val nothingIsHandledBeforeTheStart: bool = Set(Waiting, Creating, Created).contains(state.phase) implies {
    and { state.seen.handled == 0, state.seen.byGuardian == 0, state.seen.system == 0, state.seen.swallowed == 0 }
  }

  // The guardian gives the actor each message that waited, and the sender every other one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  val everyMessageHasATask: bool = state.seen.handled > 0 implies state.seen.byGuardian + state.seen.bySender > 0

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
  val nothingIsLeftBehind: bool = state.phase == Started implies (state.kept == [] and state.keptSystem == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
  val noSystemMessageIsLost: bool = {
    val waiting = if (state.held == [System]) 1 else 0
    state.systemSent == state.seen.system + state.keptSystem + waiting
  }

  // Nothing but that limit costs a message, also in a mailbox with room for one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  val onlyAShortLimitRunsOut: bool = and {
    state.seen.dead > 0 implies state.isShort,
    state.isShort implies (state.held == [] or state.held == [System]),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  val aWarningComesWithEachDeadLetter: bool = state.seen.warned == state.seen.dead

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  val onlyTheQueueOfTheUserThrows: bool = state.seen.swallowed > 0 implies state.target == Alone

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    noSystemMessageIsLost,
    onlyAShortLimitRunsOut,
    aWarningComesWithEachDeadLetter,
    onlyTheQueueOfTheUserThrows,
    nothingIsHandledBeforeTheStart,
    everyMessageHasATask,
    oneTaskForEachKept,
    sendersWaitOnlyForTheLock,
    nothingIsLeftBehind,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-290
  run lateSenderHandsItsMessageOverTest = initWith(false)
    .then(beginStart).then(sendPlain)
    .then(endFirstRun).expect(state.seen.handled == 0 and invariant)
    .then(guardianGoesOn).expect(state.seen == seenOf(1, 1, 0, false) and invariant)
    .then(sendPlain).expect(state.seen == seenOf(1, 1, 0, true) and invariant)
    .then(guardianGoesOn).expect(state.seen == seenOf(2, 1, 1, false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:282-289
  run senderThatWaitsTooLongGivesItsMessageUpTest = initWith(true)
    .then(beginStart).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(sendPlain).expect(state.seen == { ...seenOf(1, 1, 0, false), dead: 1, warned: 1 } and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), dead: 1, warned: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-304
  run systemMessageWaitsWithoutALimitTest = initWith(true)
    .then(sendSystem).then(beginStart).then(sendPlain).then(endFirstRun).expect(state.seen.system == 0 and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), system: 1 } and invariant)
    .then(sendSystem).expect(state.seen == { ...seenOf(1, 1, 0, true), system: 1 } and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), system: 2 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run echoOfAKeptMessageWaitsBehindTheOthersTest = initWith(false)
    .then(sendEcho).then(beginStart).then(sendPlain).then(endFirstRun)
    .then(guardianGoesOn).expect(state.kept == [Plain, Plain] and state.seen.handled == 1 and invariant)
    .then(guardianGoesOn).then(guardianGoesOn).then(guardianGoesOn)
    .expect(state.phase == Started and state.seen.handled == 3 and state.seen.byGuardian == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-275
  run senderBehindTheStartHandsItsMessageOverTest = initWith(true)
    .then(beginStart).then(endFirstRun).then(guardianGoesOn).then(sendEcho)
    .expect(state.seen == seenOf(2, 0, 1, false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run guardianHandsOnWhatCameBeforeTheStartTest = initWith(false)
    .then(sendPlain).then(sendPlain).expect(state.phase == Waiting and state.seen.handled == 0 and invariant)
    .then(beginStart).then(endFirstRun).expect(state.seen == seenOf(0, 0, 0, false) and invariant)
    .then(guardianGoesOn).expect(state.seen == seenOf(1, 1, 0, false) and invariant)
    .then(guardianGoesOn).then(guardianGoesOn)
    .expect(state.phase == Started and state.seen == seenOf(2, 2, 0, false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run eachKeptMessageHasATaskOfItsOwnTest = initFor(Alone, false)
    .then(sendPlain).then(sendSystem).then(beginStart).then(sendPlain).then(endFirstRun)
    .expect(state.seen == seenOf(0, 0, 0, false) and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), system: 1 } and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(2, 2, 0, false), system: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:584-592
  run roomForOneIsEnoughForAllThatWaitedTest = initFor(AloneWithRoomForOne, false)
    .then(sendPlain).then(sendPlain).then(beginStart).then(sendPlain).then(endFirstRun)
    .then(guardianGoesOn).then(guardianGoesOn).then(guardianGoesOn).then(guardianGoesOn)
    .expect(state.phase == Started and state.seen == seenOf(3, 3, 0, false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run aQueueThatThrowsCostsNoOtherMessageTest = initFor(Alone, false)
    .then(sendUnqueueable).then(sendPlain).then(beginStart).then(sendUnqueueable).then(endFirstRun)
    .expect(state.seen == seenOf(0, 0, 0, false) and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), swallowed: 1 } and invariant)
    .then(sendUnqueueable).expect(state.seen == { ...seenOf(1, 1, 0, true), swallowed: 1 } and invariant)
    .then(guardianGoesOn).expect(state.seen == { ...seenOf(1, 1, 0, false), swallowed: 3 } and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest = initWith(false)
    .then(beginStart).then(sendPlain).then(mutantFirstRunTakesKept).expect(not(nothingIsHandledBeforeTheStart))
    .then(initWith(false)).then(beginStart).then(sendPlain).then(sendPlain).then(endFirstRun)
    .then(mutantOneTaskForAll).expect(not(oneTaskForEachKept))
    .then(initFor(AloneWithRoomForOne, false)).then(sendPlain).then(sendPlain).then(beginStart).then(endFirstRun)
    .then(mutantPutsAllAhead).expect(state.seen.dead == 1 and not(onlyAShortLimitRunsOut))
    .then(initFor(Alone, false)).then(sendUnqueueable).then(sendPlain).then(beginStart).then(endFirstRun)
    .then(mutantStopsAtAThrow).expect(state.seen.dead == 1 and not(onlyAShortLimitRunsOut))
    .then(initWith(false)).then(beginStart).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(mutantSenderDoesNotWait).expect(state.seen.waits != sentIn({ ...state, sent: 1 }, Plain).seen.waits)
    .then(initWith(true)).then(beginStart).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(mutantLateSenderDispatches).expect(not(oneTaskForEachKept) and state.seen.dead == 0)
    .then(initWith(true)).then(beginStart).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(mutantGivesUpInSilence).expect(not(aWarningComesWithEachDeadLetter))
    .then(initWith(true)).then(beginStart).then(sendPlain).then(endFirstRun).then(guardianGoesOn)
    .then(mutantSystemMessageDoesNotWait).expect(state.seen.system == 1 and not(state.seen.waits))
    .then(initWith(false)).then(sendPlain).then(beginStart).then(endFirstRun)
    .then(mutantHeadRoutesKept).expect(state.phase == Started and not(everyMessageHasATask))
}
