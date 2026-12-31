// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of an owner in the Classic runtime and the drops of the values that
// still wait there: messages, replies, scheduled tasks, termination callbacks, actors (#3899).
//
// Pekko leaves such values to the garbage collector. Rust drops them on the thread that ends
// the owner, and a `Drop` of the user may panic. Every value of this model does. An owner that
// dropped its values in one go would end the process with the second panic.
//
// Each owner drops its values one by one. What a panic means follows the step of Pekko that
// hands the value on:
//
// - Each deferred reply is a future of its own, and so is each callback for the end of a
//   system. A panic there is published as an `Error` and keeps no other one back.
// - The replies of a state machine are sent in one loop. The first panic fails the machine, so
//   its supervisor replaces it, even when the machine was about to stop.
// - Unstashing into a full mailbox fails the actor once. The rest of the stash is only dropped.
// - Tasks of a closed scheduler do not run, and a panic of their drops is no failure.
//
// A system without a failure catcher has nobody to publish a panic. The first one goes to the
// caller, and callbacks behind it are dropped without a run.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210, actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36, actor/src/main/scala/org/apache/pekko/actor/FSM.scala:874-892, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428, actor/src/main/scala/org/apache/pekko/actor/Stash.scala:244-251, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:166-181, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:321-323, actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-389
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:688, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215, actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:66
// Differences: a value may fail as it is dropped, which the garbage collector never does; a system may run without a failure catcher.
module classic_leftover_drop_rules {
  // fraktor-added: two values in each place, because the second panic ends the process.
  pure val VALUES: int = 2

  // fraktor-added: how often a walk lets the state machine answer.
  pure val MAX_ANSWERS: int = 2

  // fraktor-added: where values wait. The owner of each place is an actor, a system, or a context.
  type Place =
    | Mailbox
    | LoggerMailbox
    | Stash
    | Replies
    | Watches
    | Answers
    | Tasks
    | ActorCallbacks
    | SystemCallbacks
    | UncaughtCallbacks
    | Actors
    | Context

  // fraktor-added: what the owners show outside. `answers` counts the answers of the machine.
  type Contract = {
    held: Set[Place],
    ended: Set[Place],
    answers: int,
    dropped: Place -> int,
    errors: int,
    callerPanics: int,
    told: Set[Place],
    machines: int,
    callbacksRun: int,
    othersRun: bool,
  }

  // fraktor-added: `count` if the owner of `place` has ended, or nothing.
  pure def onceEnded(c: Contract, place: Place, count: int): int =
    if (c.ended.contains(place)) count else 0

  // fraktor-added: an ended owner keeps nothing, a running one drops nothing, and no value goes twice.
  pure def everyValueGoesOnce(c: Contract): bool = and {
    c.dropped.keys().exclude(Set(Answers)).forall(p => c.dropped.get(p) == onceEnded(c, p, VALUES)),
    c.dropped.get(Answers) == c.answers * VALUES,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:874-892
  // The loop over the replies stands before `context.stop`, so its failure replaces the machine.
  pure def failedMachineIsReplaced(c: Contract): bool =
    c.machines == (if (c.held.contains(Answers)) 1 + c.answers else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  // One for each reply and each callback that fails, and one for each failure of an actor.
  pure def errorsArePublished(c: Contract): bool =
    c.errors ==
      onceEnded(c, Replies, VALUES) + onceEnded(c, SystemCallbacks, VALUES) + onceEnded(c, Stash, 1) + c.answers

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  // Without a failure catcher the first panic ends the run of the callbacks.
  pure def callbacksRunOnTheirOwn(c: Contract): bool =
    c.callbacksRun == onceEnded(c, SystemCallbacks, VALUES) + onceEnded(c, UncaughtCallbacks, 1)

  // fraktor-added: the caller gets the first panic of a system without a failure catcher, and no other.
  pure def callerGetsFirstPanic(c: Contract): bool =
    c.callerPanics == onceEnded(c, UncaughtCallbacks, 1) + onceEnded(c, Actors, 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def endIsTold(c: Contract): bool = c.told == c.ended

  // fraktor-added: the end of one owner never ends the process.
  pure def othersGoOn(c: Contract): bool = c.othersRun

  // fraktor-added: all seven rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    failedMachineIsReplaced(c),
    errorsArePublished(c),
    callbacksRunOnTheirOwn(c),
    callerGetsFirstPanic(c),
    endIsTold(c),
    othersGoOn(c),
  }
}

module classic_leftover_drop_boundary {
  import classic_leftover_drop_rules.*

  // fraktor-added: the places whose owner comes to its end.
  pure val ENDING: Set[Place] =
    Set(Mailbox, LoggerMailbox, Stash, Replies, Watches, Tasks, ActorCallbacks, SystemCallbacks, UncaughtCallbacks, Actors, Context)

  // fraktor-added: every place.
  pure val PLACES: Set[Place] = ENDING.union(Set(Answers))

  // fraktor-added: the owners, and what they have shown.
  type State = {
    held: Set[Place],
    ended: Set[Place],
    answers: int,
    dropped: Place -> int,
    errors: int,
    callerPanics: int,
    told: Set[Place],
    machines: int,
    callbacksRun: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no owner has started yet.
  pure val initial: State = {
    held: Set(),
    ended: Set(),
    answers: 0,
    dropped: PLACES.mapBy(_ => 0),
    errors: 0,
    callerPanics: 0,
    told: Set(),
    machines: 0,
    callbacksRun: 0,
    othersRun: true,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // fraktor-added: the owner of `place` starts, and two values wait there.
  pure def holding(s: State, place: Place): State = {
    ...s,
    held: s.held.union(Set(place)),
    machines: if (place == Answers) 1 else s.machines,
  }

  // fraktor-added: drops each value of `place` on its own, and tells the end of its owner.
  pure def released(s: State, place: Place): State = {
    ...s,
    ended: s.ended.union(Set(place)),
    dropped: s.dropped.set(place, VALUES),
    told: s.told.union(Set(place)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  // `Future.andThen` reports each failure to the execution context.
  pure def repliesSent(s: State): State = { ...released(s, Replies), errors: s.errors + VALUES }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  pure def callbacksDone(s: State): State = {
    ...released(s, SystemCallbacks),
    errors: s.errors + VALUES,
    callbacksRun: s.callbacksRun + VALUES,
  }

  // fraktor-added: the first callback panics, and the one behind it is dropped without a run.
  pure def callbacksCutShort(s: State): State = {
    ...released(s, UncaughtCallbacks),
    callerPanics: s.callerPanics + 1,
    callbacksRun: s.callbacksRun + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:244-251
  // The first refused message fails the actor. `finally` empties the stash.
  pure def unstashed(s: State): State = { ...released(s, Stash), errors: s.errors + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // The other places publish nothing: a mailbox fails at a parent that has forgotten the actor
  // (`:321-323`), and Pekko only forgets watches (`DeathWatch.scala:176-179`) and tasks
  // (`LightArrayRevolverScheduler.scala:200-208`).
  pure def ended(s: State, place: Place): State = match place {
    | Replies => repliesSent(s)
    | SystemCallbacks => callbacksDone(s)
    | UncaughtCallbacks => callbacksCutShort(s)
    | Stash => unstashed(s)
    | Actors => { ...released(s, Actors), callerPanics: s.callerPanics + 1 }
    | _ => released(s, place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:874-892
  // The first reply fails the machine, which its supervisor logs and replaces.
  pure def answered(s: State): State = {
    ...s,
    answers: s.answers + 1,
    dropped: s.dropped.setBy(Answers, old => old + VALUES),
    errors: s.errors + 1,
    machines: s.machines + 1,
  }

  // fraktor-added: one owner has started, and nothing else has happened.
  pure def holdsOnly(s: State, place: Place): bool =
    s.held == Set(place) and s.ended == Set() and s.answers == 0

  // fraktor-added: no owner has started yet.
  action init: bool = state' = initial

  // fraktor-added: the owner of `place` starts, once in a walk.
  action holdIn(place: Place): bool = all {
    not(state.held.contains(place)),
    state' = holding(state, place),
  }

  // fraktor-added: the owner of any place starts.
  action hold: bool = {
    nondet place = PLACES.oneOf()
    holdIn(place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action endOf(place: Place): bool = all {
    state.held.contains(place),
    not(state.ended.contains(place)),
    state' = ended(state, place),
  }

  // fraktor-added: the owner of any place comes to its end.
  action end: bool = {
    nondet place = ENDING.oneOf()
    endOf(place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:886-892
  action answer: bool = all {
    state.held.contains(Answers),
    state.answers < MAX_ANSWERS,
    state' = answered(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:874-884
  action answerAndStop: bool = all {
    state.held.contains(Answers),
    state.answers < MAX_ANSWERS,
    state' = answered(state),
  }

  // fraktor-added: stutters once an owner has ended or the machine has answered.
  action rest: bool = all {
    state.ended != Set() or state.answers > 0,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { hold, end, answer, answerAndStop, rest }

  // fraktor-added: the owner of one of `places` starts as the first one of the walk.
  action holdFirst(places: Set[Place]): bool = {
    nondet place = places.oneOf()
    all {
      state.held == Set(),
      holdIn(place),
    }
  }

  // fraktor-added: negative control, the values behind the first panic are never dropped.
  action mutantPanicLeavesRest: bool = {
    nondet place = ENDING.oneOf()
    all {
      holdsOnly(state, place),
      state' = { ...ended(state, place), dropped: state.dropped.set(place, 1) },
    }
  }

  // fraktor-added: negative control, the second panic of one place ends the process (#3899).
  action mutantSecondPanicAborts: bool = {
    nondet place = ENDING.oneOf()
    all {
      holdsOnly(state, place),
      state' = { ...ended(state, place), told: Set(), othersRun: false },
    }
  }

  // fraktor-added: negative control, the panic of a scheduled task leaves the end of the system.
  action mutantTaskPanicReachesCaller: bool = all {
    holdsOnly(state, Tasks),
    state' = { ...ended(state, Tasks), callerPanics: 1 },
  }

  // fraktor-added: negative control, a deferred reply that fails keeps the next one back.
  action mutantReplyKeepsRestBack: bool = all {
    holdsOnly(state, Replies),
    state' = { ...ended(state, Replies), errors: 1 },
  }

  // fraktor-added: negative control, a callback that fails keeps the next one back.
  action mutantCallbackKeepsRestBack: bool = all {
    holdsOnly(state, SystemCallbacks),
    state' = { ...ended(state, SystemCallbacks), errors: 1, callbacksRun: 1 },
  }

  // fraktor-added: negative control, a callback runs behind a panic that nobody has caught.
  action mutantUncaughtPanicGoesOn: bool = all {
    holdsOnly(state, UncaughtCallbacks),
    state' = { ...ended(state, UncaughtCallbacks), callbacksRun: VALUES },
  }

  // fraktor-added: negative control, a machine that stays drops only the reply that failed.
  action mutantStayLeavesReply: bool = all {
    holdsOnly(state, Answers),
    state' = { ...answered(state), dropped: state.dropped.set(Answers, 1) },
  }

  // fraktor-added: negative control, a machine stops although one of its last replies has failed.
  action mutantFailedStopEndsMachine: bool = all {
    holdsOnly(state, Answers),
    state' = { ...answered(state), errors: 0, machines: 1, told: Set(Answers) },
  }

  // fraktor-added: negative control, the panic of a message in a mailbox is published as an `Error`.
  action mutantMailboxPanicIsAnError: bool = all {
    holdsOnly(state, Mailbox),
    state' = { ...ended(state, Mailbox), errors: 1 },
  }

  // fraktor-added: walks of one owner that may take `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { holdFirst(ENDING), mutantPanicLeavesRest, rest }

  // fraktor-added: walks of one owner that may take `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { holdFirst(ENDING), mutantSecondPanicAborts, rest }

  // fraktor-added: walks of a scheduler that may take `mutantTaskPanicReachesCaller`.
  action mutantStepTaskPanicReachesCaller: bool = any { holdFirst(Set(Tasks)), mutantTaskPanicReachesCaller, rest }

  // fraktor-added: walks of deferred replies that may take `mutantReplyKeepsRestBack`.
  action mutantStepReplyKeepsRestBack: bool = any { holdFirst(Set(Replies)), mutantReplyKeepsRestBack, rest }

  // fraktor-added: walks of a system that may take `mutantCallbackKeepsRestBack`.
  action mutantStepCallbackKeepsRestBack: bool = any {
    holdFirst(Set(SystemCallbacks)),
    mutantCallbackKeepsRestBack,
    rest,
  }

  // fraktor-added: walks of a system without a failure catcher that may take `mutantUncaughtPanicGoesOn`.
  action mutantStepUncaughtPanicGoesOn: bool = any {
    holdFirst(Set(UncaughtCallbacks)),
    mutantUncaughtPanicGoesOn,
    rest,
  }

  // fraktor-added: walks of a state machine that may take `mutantStayLeavesReply`.
  action mutantStepStayLeavesReply: bool = any { holdFirst(Set(Answers)), mutantStayLeavesReply, rest }

  // fraktor-added: walks of a state machine that may take `mutantFailedStopEndsMachine`.
  action mutantStepFailedStopEndsMachine: bool = any { holdFirst(Set(Answers)), mutantFailedStopEndsMachine, rest }

  // fraktor-added: walks of a mailbox that may take `mutantMailboxPanicIsAnError`.
  action mutantStepMailboxPanicIsAnError: bool = any { holdFirst(Set(Mailbox)), mutantMailboxPanicIsAnError, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.ended.subseteq(state.held),
    not(state.ended.contains(Answers)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:688
  // A plain task does not run as the scheduler closes. It is only dropped.
  run closedSchedulerDropsEveryTaskTest = init
    .then(holdIn(Tasks))
    .then(endOf(Tasks))
    .expect(state.dropped.get(Tasks) == VALUES and state.errors == 0 and state.callerPanics == 0)
    .expect(state.told == Set(Tasks) and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36
  run everyDeferredReplyFailsOnItsOwnTest = init
    .then(holdIn(Replies))
    .then(endOf(Replies))
    .expect(state.dropped.get(Replies) == VALUES and state.errors == VALUES and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:66
  run failedReplyReplacesMachineTest = init
    .then(holdIn(Answers))
    .then(answer)
    .expect(state.dropped.get(Answers) == VALUES and state.machines == 2 and state.errors == 1)
    .then(answerAndStop)
    .expect(state.dropped.get(Answers) == 2 * VALUES and state.machines == 3 and state.told == Set())
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215
  run everyCallbackRunsTest = init
    .then(holdIn(SystemCallbacks))
    .then(endOf(SystemCallbacks))
    .expect(state.callbacksRun == VALUES and state.errors == VALUES and state.callerPanics == 0 and invariant)

  // fraktor-added: without a failure catcher the caller gets the first panic.
  run uncaughtPanicReachesCallerOnceTest = init
    .then(holdIn(UncaughtCallbacks))
    .then(endOf(UncaughtCallbacks))
    .expect(state.dropped.get(UncaughtCallbacks) == VALUES and state.callbacksRun == 1)
    .expect(state.callerPanics == 1 and invariant)

  // fraktor-added: every owner starts and ends in one walk, so the invariant sums up all of them.
  run everyOwnerDropsItsValuesTest = init
    .then(holdIn(Mailbox)).then(endOf(Mailbox))
    .then(holdIn(LoggerMailbox)).then(endOf(LoggerMailbox))
    .then(holdIn(Stash)).then(endOf(Stash))
    .then(holdIn(Replies)).then(endOf(Replies))
    .then(holdIn(Watches)).then(endOf(Watches))
    .then(holdIn(Tasks)).then(endOf(Tasks))
    .then(holdIn(ActorCallbacks)).then(endOf(ActorCallbacks))
    .then(holdIn(SystemCallbacks)).then(endOf(SystemCallbacks))
    .then(holdIn(UncaughtCallbacks)).then(endOf(UncaughtCallbacks))
    .then(holdIn(Actors)).then(endOf(Actors))
    .then(holdIn(Context)).then(endOf(Context))
    .expect(ENDING.forall(p => state.dropped.get(p) == VALUES) and state.told == ENDING)
    .expect(state.errors == 5 and state.callerPanics == 2 and invariant)

  // fraktor-added: negative control breaks `everyValueGoesOnce`.
  run mutantPanicLeavesRestTest = init
    .then(holdIn(Tasks))
    .then(mutantPanicLeavesRest)
    .expect(not(everyValueGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `endIsTold` and `othersGoOn`.
  run mutantSecondPanicAbortsTest = init
    .then(holdIn(Tasks))
    .then(mutantSecondPanicAborts)
    .expect(not(endIsTold(view(state))) and not(othersGoOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `callerGetsFirstPanic`.
  run mutantTaskPanicReachesCallerTest = init
    .then(holdIn(Tasks))
    .then(mutantTaskPanicReachesCaller)
    .expect(not(callerGetsFirstPanic(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `errorsArePublished` for the replies.
  run mutantReplyKeepsRestBackTest = init
    .then(holdIn(Replies))
    .then(mutantReplyKeepsRestBack)
    .expect(not(errorsArePublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `callbacksRunOnTheirOwn`.
  run mutantCallbackKeepsRestBackTest = init
    .then(holdIn(SystemCallbacks))
    .then(mutantCallbackKeepsRestBack)
    .expect(not(callbacksRunOnTheirOwn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `callbacksRunOnTheirOwn` without a failure catcher.
  run mutantUncaughtPanicGoesOnTest = init
    .then(holdIn(UncaughtCallbacks))
    .then(mutantUncaughtPanicGoesOn)
    .expect(not(callbacksRunOnTheirOwn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoesOnce` for the machine.
  run mutantStayLeavesReplyTest = init
    .then(holdIn(Answers))
    .then(mutantStayLeavesReply)
    .expect(not(everyValueGoesOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failedMachineIsReplaced`.
  run mutantFailedStopEndsMachineTest = init
    .then(holdIn(Answers))
    .then(mutantFailedStopEndsMachine)
    .expect(not(failedMachineIsReplaced(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `errorsArePublished` for a mailbox.
  run mutantMailboxPanicIsAnErrorTest = init
    .then(holdIn(Mailbox))
    .then(mutantMailboxPanicIsAnError)
    .expect(not(errorsArePublished(view(state))) and not(invariant))
}
