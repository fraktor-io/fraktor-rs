// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a mailbox type of the user's is given for the queue of an actor, and how long that queue
// lives (#3553).
//
// - The reference of the actor comes first. The mailbox type then gets that reference and the
//   system, so its queue may keep both.
// - A balancing dispatcher asks its mailbox type once for the whole team, before any member exists,
//   and gives it neither.
// - What is sent to the actor while the mailbox type is at work waits for a top-level actor and for a
//   router, which have a cell without a mailbox until then. The cell of any other actor has no
//   mailbox to put it in, and it is lost.
// - A router passes what it is sent on to its routees, without its own queue.
// - A pool makes its first routee after its own queue, so the mailbox type is asked again before the
//   pool has started. What the pool is sent until then waits, whatever its kind, and is handled in the
//   order in which it was sent (#3650). A pool with a resizer resizes for a message before it handles
//   what was sent after that message.
// - A stop or a watch waits as well, and a router that was stopped before its start stops at once then.
// - A mailbox type that throws leaves no queue. The caller gets the failure, or, for a top-level
//   actor, already has the reference.
// - A restart keeps the queue. A stop takes the mailbox away from the actor, and nothing leads to
//   the queue any more: not the actor, even if its reference lives on, and not the queue itself,
//   though it keeps the reference. Only a sender that is still inside the queue keeps it until it
//   returns. The queue of a team stays, as it belongs to the dispatcher.
// - A child whose first run the executor rejects has its queue already. It stays with its parent,
//   and its queue goes when the parent stops.
//
// Pekko lets the garbage collector take a queue that nothing leads to. Here the queue is gone at
// once, and `queue` says whether something still leads to it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:655-670, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:349-368, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:120-125, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:136-165, actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:70-104, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:78-134, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:315-351, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-122, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-265, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:666-763, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:730-733, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-142, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:203-290, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-150, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-190, actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:295-325
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxConfigSpec.scala:237-269
// Differences: none.
module mailbox_type_owner_contract {
  // fraktor-added: a bound on the steps of one walk.
  pure val MOST: int = 8

  // fraktor-added: a bound on what waits for the start of one actor.
  pure val MOST_WAITING: int = 3

  // A child of an actor, an actor that the system creates below `/user`, a child on a balancing
  // dispatcher that has no member yet, a child that routes to one actor, and a pool of one routee, as a
  // child and below `/user`. The resizer of a pool adds one routee for the first word.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:666-763
  type Way = Child | TopLevel | Member | Router | Pool | TopLevelPool

  // What an actor is sent before its start: a word, which a router passes on to a routee, one more
  // routee for a router (`AddRoutee`), and the question how many routees it has (`GetRoutees`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:142-190
  type Sent = Word | Add | Ask

  // `Created` is while the mailbox type is at work, `Preparing` while it is at work for the first
  // routee of a pool, and `Stranded` once the executor has rejected the first run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:78-134
  type Life = Unborn | Created | Preparing | Refused | Stranded | Alive | Closed

  // What the mailbox type was given.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:655-670
  type Asked = NotAsked | WithActorAndSystem | WithNothing

  // What the caller that creates the actor got.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:318-351
  type Answer = NoAnswer | Returned | Threw

  // Who ends the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285
  type End = ByItself | WithItsParent | WithTheSystem

  // `reference` says whether the actor has a reference, `queue` whether something leads to its queue,
  // and `made` counts the queues made for it. `waiting` is what was sent before the start, in its order,
  // and `stopping` a stop that came before it. `inside` is a sender that has not returned from the queue.
  // `due` counts the words that the actor is to handle, and `got` those that it has handled. For a
  // router, its routees handle them. `routees` counts the routees of a running router, and `answers` has
  // what it said to each question.
  // fraktor-added: one record for the actor and its queue.
  type State = {
    way: Way, life: Life, reference: bool, asked: Asked, answer: Answer, queue: bool, made: int,
    waiting: List[Sent], stopping: bool, inside: bool, due: int, got: int, routees: int,
    answers: List[int], steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor does not exist yet.
  pure val initial: State = {
    way: Child, life: Unborn, reference: false, asked: NotAsked, answer: NoAnswer, queue: false,
    made: 0, waiting: List(), stopping: false, inside: false, due: 0, got: 0, routees: 0,
    answers: List(), steps: 0,
  }

  // fraktor-added: 1 for a message, and 0 for none.
  pure def count(isThere: bool): int = if (isThere) 1 else 0

  // The parent of a pool below `/user` starts it later.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:705-714
  pure def isTopLevel(way: Way): bool = Set(TopLevel, TopLevelPool).contains(way)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:117-121
  pure def isPool(way: Way): bool = Set(Pool, TopLevelPool).contains(way)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorRef.scala:55-63
  pure def isRouter(way: Way): bool = way == Router or isPool(way)

  // The dispatcher of a team makes its queue before the member has a reference. A top-level actor is
  // returned to its caller before the guardian gives it a cell and a queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:705-714
  pure def created(s: State, way: Way): State = {
    ...s, way: way, life: Created, reference: way != Member,
    asked: if (way == Member) WithNothing else WithActorAndSystem,
    answer: if (isTopLevel(way)) Returned else NoAnswer, steps: s.steps + 1,
  }

  // A top-level actor and a router are repointable: they begin with an `UnstartedCell`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-133
  pure def beginsUnstarted(way: Way): bool = way == TopLevel or isRouter(way)

  // fraktor-added: the actor has a reference and has not started.
  pure def isStarting(s: State): bool = Set(Created, Preparing).contains(s.life)

  // The cell of a child has no mailbox yet, so the send throws and the cell logs it. An
  // `UnstartedCell` has a queue of its own for what comes too early, whatever its kind.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  pure def sentEarly(s: State, sent: Sent): State =
    if (beginsUnstarted(s.way))
      { ...s, waiting: s.waiting.append(sent), due: s.due + count(sent == Word), steps: s.steps + 1 }
    else { ...s, steps: s.steps + 1 }

  // A running actor takes one message. The resizer adds a routee for the first word, and `Resize` goes
  // to the head of the pool ahead of the word.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:302-325
  pure def handled(s: State, sent: Sent): State =
    match sent {
      | Word => { ...s, got: s.got + 1, routees: s.routees + count(isPool(s.way) and s.got == 0) }
      | Add => { ...s, routees: s.routees + 1 }
      | Ask => { ...s, answers: s.answers.append(s.routees) }
    }

  // The start is over. `replaceWith` hands over what has waited: a stop, which is a system message,
  // comes first, and everything else in the order in which it was sent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def started(s: State): State =
    if (s.stopping) { ...s, life: Closed, answer: Returned, queue: false, waiting: List() }
    else s.waiting.foldl(
      { ...s, life: Alive, answer: Returned, waiting: List(), routees: count(isRouter(s.way)) },
      (acc, sent) => handled(acc, sent))

  // The mailbox type has returned the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:78-134
  pure def queued(s: State): State = { ...s, reference: true, queue: true, made: 1, steps: s.steps + 1 }

  // The queue of a pool is there before the pool makes its first routee, and any other actor starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  pure def afterQueue(s: State): State =
    if (isPool(s.way)) { ...queued(s), life: Preparing } else started(queued(s))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  pure def refused(s: State): State = {
    ...s, life: Refused, answer: if (isTopLevel(s.way)) Returned else Threw, queue: false,
    waiting: List(), steps: s.steps + 1,
  }

  // fraktor-added: a message that the actor handles at once.
  pure def told(s: State): State = { ...handled(s, Word), due: s.due + 1, steps: s.steps + 1 }

  // fraktor-added: a sender enters the queue and does not return yet.
  pure def entered(s: State): State = { ...s, inside: true, steps: s.steps + 1 }

  // The sender returns. A closed actor does not handle the message, and the queue goes with the
  // sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285
  pure def left(s: State): State = {
    ...s, inside: false, due: s.due + count(s.life == Alive), got: s.got + count(s.life == Alive),
    queue: s.life == Alive or s.way == Member, steps: s.steps + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285
  pure def closed(s: State): State = {
    ...s, life: Closed, queue: s.inside or s.way == Member, routees: 0, steps: s.steps + 1,
  }

  // The parent stops its children, and the system ends every actor. A stranded child has been given
  // to nobody who could stop it. The queue of a team goes with the dispatchers of the system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:73-90
  pure def endsOf(s: State): Set[End] =
    if (s.life == Stranded) Set(WithItsParent, WithTheSystem)
    else match s.way {
      | Child => Set(ByItself, WithItsParent, WithTheSystem)
      | TopLevel => Set(ByItself, WithTheSystem)
      | Member => Set(ByItself, WithItsParent)
      | Router => Set(ByItself, WithItsParent, WithTheSystem)
      | Pool => Set(ByItself, WithItsParent, WithTheSystem)
      | TopLevelPool => Set(ByItself, WithTheSystem)
    }

  // fraktor-added: the actor does not exist yet.
  action init: bool = state' = initial

  // fraktor-added: the state after a step, while the walk has steps left.
  action take(after: State): bool = all { state.steps < MOST, state' = after }

  // fraktor-added: a named run picks how the actor is created.
  action createAs(way: Way): bool = all { state.life == Unborn, take(created(state, way)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:666-763
  action create: bool = {
    nondet way = Set(Child, TopLevel, Member, Router, Pool, TopLevelPool).oneOf()
    createAs(way)
  }

  // fraktor-added: a named run picks what the actor is sent.
  action sendThisEarly(sent: Sent): bool = all {
    isStarting(state), state.way != Member, not(state.stopping), state.waiting.length() < MOST_WAITING,
    take(sentEarly(state, sent)),
  }

  // The mailbox type sends the message itself, or gives the reference away.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179
  action sendEarly: bool = {
    nondet sent = (if (isRouter(state.way)) Set(Word, Add, Ask) else Set(Word)).oneOf()
    sendThisEarly(sent)
  }

  // A stop that comes before the start of a router, after the watch of another actor. Neither the head
  // nor its parent knows a pool by then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:254-303
  action stopEarly: bool = all {
    isStarting(state), isRouter(state.way), not(state.stopping), state.waiting.length() == 0,
    take({ ...state, stopping: true, steps: state.steps + 1 }),
  }

  // The mailbox type returns the queue. The actor starts, unless it is a pool.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:120-125
  action makeQueue: bool = all { state.life == Created, take(afterQueue(state)) }

  // The mailbox type returns the queue of the first routee, and the pool starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  action startPool: bool = all {
    state.life == Preparing, take({ ...started(state), steps: state.steps + 1 }),
  }

  // The mailbox type throws for the first routee. The parent of a pool below `/user` would fail.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762
  action refuseRoutee: bool = all { state.life == Preparing, state.way == Pool, take(refused(state)) }

  // The executor rejects the first run twice, after the parent has taken the child in.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:136-165
  action makeQueueAndStrand: bool = all {
    state.life == Created, state.way == Child,
    take({ ...queued(state), life: Stranded, answer: Threw }),
  }

  // The mailbox type throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  action refuseQueue: bool = all { state.life == Created, take(refused(state)) }

  // fraktor-added: a message for a running actor.
  action send: bool = all { state.life == Alive, take(told(state)) }

  // A send that is still under way when the next step comes. A router has no send in its queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:142-150
  action enterQueue: bool = all {
    state.life == Alive, not(isRouter(state.way)), not(state.inside), take(entered(state)),
  }

  // fraktor-added: the send that is under way ends.
  action leaveQueue: bool = all { state.inside, take(left(state)) }

  // The actor fails and its parent restarts it. The mailbox stays. What a router is sent does not
  // make the router itself fail.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-122
  action restart: bool = all {
    state.life == Alive, not(isRouter(state.way)), take({ ...state, steps: state.steps + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285
  action close: bool = {
    nondet end = endsOf(state).oneOf()
    all { Set(Alive, Stranded).contains(state.life), take(closed(state)) }
  }

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all {
    state.steps >= MOST or state.life == Refused or (state.life == Closed and not(state.inside)),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    create, sendEarly, stopEarly, makeQueue, makeQueueAndStrand, startPool, refuseQueue, refuseRoutee, send,
    enterQueue, leaveQueue, restart, close, rest,
  }

  // fraktor-added: negative control, the mailbox type is not told whose queue it makes.
  action mutantOwnerIsMissing: bool = all {
    state.life == Unborn, take({ ...created(state, Child), asked: WithNothing }),
  }

  // fraktor-added: negative control, the queue of a team is made for one of its members.
  action mutantTeamGetsAnOwner: bool = all {
    state.life == Unborn, take({ ...created(state, Member), asked: WithActorAndSystem }),
  }

  // fraktor-added: negative control, the queue is there before the actor has a reference.
  action mutantQueueComesFirst: bool = all {
    state.life == Unborn,
    take({ ...created(state, Child), reference: false, asked: WithNothing, queue: true, made: 1 }),
  }

  // fraktor-added: negative control, the queue outlives the mailbox of its actor.
  action mutantQueueOutlivesTheActor: bool = all {
    state.life == Alive, state.way != Member, not(state.inside), take({ ...closed(state), queue: true }),
  }

  // fraktor-added: negative control, the queue goes while a sender is in it.
  action mutantQueueGoesUnderASender: bool = all {
    state.life == Alive, state.way != Member, state.inside, take({ ...closed(state), queue: false }),
  }

  // fraktor-added: negative control, a top-level actor loses what was sent before it had a queue.
  action mutantEarlyMessageIsLost: bool = all {
    state.life == Created, state.way == TopLevel, state.waiting == List(Word),
    take({ ...afterQueue(state), got: 0 }),
  }

  // fraktor-added: negative control, a router loses what was sent before it had a queue.
  action mutantRouterLosesAnEarlyMessage: bool = all {
    state.life == Created, state.way == Router, state.waiting == List(Word),
    take({ ...afterQueue(state), got: 0 }),
  }

  // fraktor-added: negative control, a question that comes once the pool has its queue overtakes the
  // routee that still waits (#3650).
  action mutantQuestionOvertakesTheBacklog: bool = all {
    state.life == Preparing, state.way == Pool, state.waiting == List(Add, Ask),
    take({ ...started({ ...state, waiting: List(Ask, Add) }), steps: state.steps + 1 }),
  }

  // fraktor-added: negative control, a question overtakes the resize for a word that was sent before it.
  action mutantQuestionOvertakesTheResize: bool = all {
    state.life == Preparing, state.way == TopLevelPool, state.waiting == List(Word, Ask),
    take({ ...started({ ...state, waiting: List(Ask, Word) }), steps: state.steps + 1 }),
  }

  // fraktor-added: negative control, a pool loses a stop that came before its start.
  action mutantEarlyStopIsLost: bool = all {
    state.life == Preparing, state.way == Pool, state.stopping,
    take({ ...started({ ...state, stopping: false }), steps: state.steps + 1 }),
  }

  // fraktor-added: the walks of some ways only, in which one message of each of these sets comes before
  // the start.
  action stepTowards(needed: Set[Way], early: List[Set[Sent]]): bool =
    if (state.life == Unborn) {
      nondet way = needed.oneOf()
      any { createAs(way) }
    } else if (isStarting(state) and state.waiting.length() < early.length()) {
      nondet sent = early[state.waiting.length()].oneOf()
      any { sendThisEarly(sent), makeQueue, startPool }
    } else step

  // fraktor-added: the walks in which a question follows what changes the routees of a starting pool.
  action stepOfAStartingPool: bool = stepTowards(Set(Pool, TopLevelPool), List(Set(Add, Word), Set(Ask)))

  // fraktor-added: the walks that `mutantOwnerIsMissing` is in.
  action mutantStepOwnerIsMissing: bool = any { step, mutantOwnerIsMissing }

  // fraktor-added: the walks that `mutantTeamGetsAnOwner` is in.
  action mutantStepTeamGetsAnOwner: bool = any { step, mutantTeamGetsAnOwner }

  // fraktor-added: the walks that `mutantQueueComesFirst` is in.
  action mutantStepQueueComesFirst: bool = any { step, mutantQueueComesFirst }

  // fraktor-added: the walks that `mutantQueueOutlivesTheActor` is in.
  action mutantStepQueueOutlivesTheActor: bool = any { step, mutantQueueOutlivesTheActor }

  // fraktor-added: the walks that `mutantQueueGoesUnderASender` is in.
  action mutantStepQueueGoesUnderASender: bool = any { stepTowards(Set(Child), List()), mutantQueueGoesUnderASender }

  // fraktor-added: the walks that `mutantEarlyMessageIsLost` is in.
  action mutantStepEarlyMessageIsLost: bool = any { stepTowards(Set(TopLevel), List(Set(Word))), mutantEarlyMessageIsLost }

  // fraktor-added: the walks that `mutantRouterLosesAnEarlyMessage` is in.
  action mutantStepRouterLosesAnEarlyMessage: bool =
    any { stepTowards(Set(Router), List(Set(Word))), mutantRouterLosesAnEarlyMessage }

  // fraktor-added: the walks that `mutantQuestionOvertakesTheBacklog` is in.
  action mutantStepQuestionOvertakesTheBacklog: bool =
    any { stepTowards(Set(Pool), List(Set(Add), Set(Ask))), mutantQuestionOvertakesTheBacklog }

  // fraktor-added: the walks that `mutantQuestionOvertakesTheResize` is in.
  action mutantStepQuestionOvertakesTheResize: bool =
    any { stepTowards(Set(TopLevelPool), List(Set(Word), Set(Ask))), mutantQuestionOvertakesTheResize }

  // fraktor-added: the walks that `mutantEarlyStopIsLost` is in.
  action mutantStepEarlyStopIsLost: bool = any { stepTowards(Set(Pool), List()), mutantEarlyStopIsLost }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:120-125
  val theMailboxTypeGetsTheActor: bool =
    (state.asked == WithActorAndSystem) == (state.life != Unborn and state.way != Member)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:73
  val aTeamGetsAQueueOfNobody: bool =
    (state.asked == WithNothing) == (state.life != Unborn and state.way == Member)

  // The queue of a team is made without a member, but nobody has a queue before the reference is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:78-105
  val theReferenceComesFirst: bool = (state.asked == WithActorAndSystem or state.queue) implies state.reference

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-122
  val anActorGetsOneQueue: bool =
    if (state.life == Refused) state.made <= count(isPool(state.way))
    else state.made == count(Set(Preparing, Stranded, Alive, Closed).contains(state.life))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  val aRefusalLeavesNoQueue: bool = Set(Unborn, Created, Refused).contains(state.life) implies not(state.queue)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285
  val aClosedActorHasNoQueue: bool =
    (state.life == Closed and state.way != Member and not(state.inside)) implies not(state.queue)

  // fraktor-added: a queue does not go under the hands of the actor or of a sender.
  val aQueueInUseStays: bool =
    (Set(Preparing, Stranded, Alive).contains(state.life) or state.inside) implies state.queue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:73-90
  val aTeamKeepsItsQueue: bool = (state.way == Member and state.made > 0) implies state.queue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  val nothingIsLost: bool =
    state.life == Alive implies (state.got == state.due and state.waiting.length() == 0 and not(state.stopping))

  // Only `AddRoutee` and the resizer add routees here, so a later question never gets a smaller number.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-190
  val theAnswersFollowTheChanges: bool =
    state.answers.indices().forall(i => and {
      state.answers[i] >= 1,
      state.life == Alive implies state.answers[i] <= state.routees,
      i > 0 implies state.answers[i - 1] <= state.answers[i],
    })

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    theMailboxTypeGetsTheActor,
    aTeamGetsAQueueOfNobody,
    theReferenceComesFirst,
    anActorGetsOneQueue,
    aRefusalLeavesNoQueue,
    aClosedActorHasNoQueue,
    aQueueInUseStays,
    aTeamKeepsItsQueue,
    nothingIsLost,
    theAnswersFollowTheChanges,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:120-125
  run aChildOwnsItsQueueUntilItStopsTest = init
    .then(createAs(Child))
    .expect(state.reference and state.asked == WithActorAndSystem and not(state.queue) and state.answer == NoAnswer)
    .then(makeQueue).then(send).then(restart)
    .expect(state.queue and state.made == 1 and state.got == 1 and state.answer == Returned and invariant)
    .then(close).expect(not(state.queue) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-290
  run anUnstartedCellKeepsAnEarlyMessageTest = init
    .then(createAs(TopLevel)).then(sendThisEarly(Word)).then(makeQueue).expect(state.got == 1 and invariant)
    .then(init).then(createAs(Router)).then(sendThisEarly(Word)).then(makeQueue).expect(state.got == 1 and invariant)
    .then(init).then(createAs(Child)).then(sendThisEarly(Word)).then(makeQueue).expect(state.got == 0 and invariant)

  // A question that comes after `AddRoutee` counts the new routee, also when the queue of the pool was
  // made in between.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run aStartingPoolKeepsTheOrderTest = init
    .then(createAs(Pool)).then(sendThisEarly(Add)).then(makeQueue).then(sendThisEarly(Ask))
    .expect(state.queue and state.answer == NoAnswer and state.answers == List() and invariant)
    .then(startPool).expect(state.answers == List(2) and state.routees == 2 and invariant)
    .then(init).then(createAs(TopLevelPool)).then(sendThisEarly(Ask)).then(makeQueue)
    .then(sendThisEarly(Word)).then(sendThisEarly(Ask))
    .then(startPool).expect(state.answers == List(1, 2) and state.got == 1 and invariant)
    .then(init).then(createAs(Router)).then(sendThisEarly(Add)).then(sendThisEarly(Ask))
    .then(makeQueue).expect(state.answers == List(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:254-303
  run anEarlyStopWaitsForTheStartTest = init
    .then(createAs(Pool)).then(stopEarly).then(makeQueue).expect(state.queue and invariant)
    .then(startPool)
    .expect(state.life == Closed and state.answer == Returned and not(state.queue) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:745-762
  run aPoolWithoutItsRouteeIsRefusedTest = init
    .then(createAs(Pool)).then(makeQueue).then(refuseRoutee)
    .expect(state.answer == Threw and state.made == 1 and not(state.queue) and invariant)

  // fraktor-added: the actor stops while a sender is in its queue.
  run aSenderKeepsTheQueueUntilItReturnsTest = init
    .then(createAs(Child)).then(makeQueue).then(enterQueue)
    .then(close).expect(state.queue and invariant)
    .then(leaveQueue).expect(not(state.queue) and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:73-90
  run aTeamKeepsItsQueueTest = init
    .then(createAs(Member)).expect(state.asked == WithNothing and not(state.reference))
    .then(makeQueue).then(close).expect(state.queue and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  run aRefusalLeavesNoQueueTest = init
    .then(createAs(Child)).then(refuseQueue).expect(state.answer == Threw and not(state.queue) and invariant)
    .then(init).then(createAs(TopLevel)).then(refuseQueue).expect(state.answer == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:348-349
  run aStrandedChildKeepsItsQueueUntilItsParentStopsTest = init
    .then(createAs(Child)).then(makeQueueAndStrand)
    .expect(state.answer == Threw and state.queue and not(endsOf(state).contains(ByItself)) and invariant)
    .then(close).expect(not(state.queue) and invariant)

  // fraktor-added: `mutantOwnerIsMissing` breaks the contract.
  run mutantOwnerIsMissingTest = init.then(mutantOwnerIsMissing)
    .expect(not(theMailboxTypeGetsTheActor) and not(invariant))

  // fraktor-added: `mutantTeamGetsAnOwner` breaks the contract.
  run mutantTeamGetsAnOwnerTest = init.then(mutantTeamGetsAnOwner)
    .expect(not(aTeamGetsAQueueOfNobody) and not(theReferenceComesFirst) and not(invariant))

  // fraktor-added: `mutantQueueComesFirst` breaks the contract.
  run mutantQueueComesFirstTest = init.then(mutantQueueComesFirst)
    .expect(not(theReferenceComesFirst) and not(anActorGetsOneQueue) and not(invariant))

  // fraktor-added: `mutantQueueOutlivesTheActor` breaks the contract.
  run mutantQueueOutlivesTheActorTest = init.then(createAs(Child)).then(makeQueue)
    .then(mutantQueueOutlivesTheActor).expect(not(aClosedActorHasNoQueue) and not(invariant))

  // fraktor-added: `mutantQueueGoesUnderASender` breaks the contract.
  run mutantQueueGoesUnderASenderTest = init.then(createAs(Child)).then(makeQueue).then(enterQueue)
    .then(mutantQueueGoesUnderASender).expect(not(aQueueInUseStays) and not(invariant))

  // fraktor-added: `mutantEarlyMessageIsLost` breaks the contract.
  run mutantEarlyMessageIsLostTest = init.then(createAs(TopLevel)).then(sendThisEarly(Word))
    .then(mutantEarlyMessageIsLost).expect(not(nothingIsLost) and not(invariant))

  // fraktor-added: `mutantRouterLosesAnEarlyMessage` breaks the contract.
  run mutantRouterLosesAnEarlyMessageTest = init.then(createAs(Router)).then(sendThisEarly(Word))
    .then(mutantRouterLosesAnEarlyMessage).expect(not(nothingIsLost) and not(invariant))

  // fraktor-added: `mutantQuestionOvertakesTheBacklog` breaks the order of the messages.
  run mutantQuestionOvertakesTheBacklogTest = init
    .then(createAs(Pool)).then(sendThisEarly(Add)).then(makeQueue).then(sendThisEarly(Ask))
    .then(mutantQuestionOvertakesTheBacklog)
    .expect(state.answers == List(1) and started({ ...state, waiting: List(Add, Ask) }).answers != List(1))

  // fraktor-added: `mutantQuestionOvertakesTheResize` breaks the order of the messages.
  run mutantQuestionOvertakesTheResizeTest = init
    .then(createAs(TopLevelPool)).then(sendThisEarly(Word)).then(makeQueue).then(sendThisEarly(Ask))
    .then(mutantQuestionOvertakesTheResize).expect(state.answers == List(1) and state.routees == 2)

  // fraktor-added: `mutantEarlyStopIsLost` breaks the contract.
  run mutantEarlyStopIsLostTest = init.then(createAs(Pool)).then(makeQueue).then(stopEarly)
    .then(mutantEarlyStopIsLost).expect(state.life == Alive and state.queue)
}
