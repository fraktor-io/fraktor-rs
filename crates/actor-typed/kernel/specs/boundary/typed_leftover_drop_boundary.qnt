// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of a typed actor and the drops of what waits in its containers: the
// messages in its mailbox and in a stash buffer, the functions of its message adapters, and the
// messages of its timers (#3899). The actors that the typed kernel brings along keep messages of
// the user too: the controllers of reliable delivery, the supervisor that waits to restart an
// actor, a group router that does not know its routees yet, the scope in which an effector runs an
// aggregate, and the guardian of a system that starts (#3906).
//
// Pekko leaves such values to the garbage collector. Rust drops them on the thread that ends
// the actor, and a `Drop` of the user may panic. Every value of this model does. A container
// that dropped its values in one go would end the process with the second panic.
//
// Each container drops its values one by one and keeps the panics inside, so `PostStop` still
// runs and the parent is still told. The mailbox hands its messages to the dead letters first.
// A panic there ends the hand-over, as in Pekko, whose `cleanUp` has no `try`. The messages
// behind it are dropped and reach no dead letters. The failure goes to the parent, which has
// forgotten the actor by then and publishes no `Error` (`FaultHandling.scala:321-323`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:321-323, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-340, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:417-419, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:606-628, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:330-353, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:445-468, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-291, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/GroupRouterImpl.scala:85-104, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:40-54, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:192-230
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashBufferSpec.scala:221
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module typed_leftover_drop_rules {
  // fraktor-added: two values in each container, because the second panic ends the process.
  pure val VALUES: int = 2

  // fraktor-added: the containers. The first four belong to one actor, the target, and each of
  // the others to an owner of its own:
  // - `Unconfirmed`: sent by a producer controller (`ProducerControllerImpl.scala:417-419`).
  // - `Undelivered`: behind the message that the consumer of a consumer controller has not
  //   confirmed (`ConsumerControllerImpl.scala:606-628`).
  // - `Assigned`: given to a worker by a work pulling controller
  //   (`WorkPullingProducerControllerImpl.scala:343-353`).
  // - `Unassigned`: waits there for a worker with demand (`:333-336`).
  // - `Storing`: waits there for the durable queue to store it (`:445-459`).
  // - `Backoff`: waits for a restart (`Supervision.scala:282-291`).
  // - `Group`: waits for the routees of a group router (`GroupRouterImpl.scala:85-104`).
  // - `Effector`: the unstashes that an aggregate asked its effector for, which does them one by
  //   one (`StashManagement.scala:77-105`). The actor ends before the effector takes them.
  // - `Guardian`: came before the start of the system (`GuardianStartupBehavior.scala:40-54`),
  //   behind the message at which the guardian fails (`StashBufferImpl.scala:192-230`).
  type Holder =
    | Mailbox
    | Stash
    | Adapters
    | Timers
    | Unconfirmed
    | Undelivered
    | Assigned
    | Unassigned
    | Storing
    | Backoff
    | Group
    | Effector
    | Guardian

  // fraktor-added: what the actors show outside. Of a container in `gone` both values were
  // dropped, and of one in `cutShort` only the first.
  type Contract = {
    hasEnded: bool,
    held: Set[Holder],
    waiting: Set[Holder],
    ended: Set[Holder],
    gone: Set[Holder],
    cutShort: Set[Holder],
    errors: int,
    deadLetters: int,
    postStops: int,
    parentTold: bool,
    told: Set[Holder],
    othersRun: bool,
  }

  // fraktor-added: an ended actor keeps nothing, and a running one drops nothing.
  pure def nothingStaysBehind(c: Contract): bool = and {
    c.cutShort == Set(),
    c.held.forall(h => c.gone.contains(h) == c.hasEnded),
    c.ended.subseteq(c.gone),
    c.waiting.forall(h => not(c.gone.contains(h))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  pure def handOverStopsAtPanic(c: Contract): bool =
    c.deadLetters == (if (c.hasEnded and c.held.contains(Mailbox)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:321-323
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:329-340
  pure def postStopRunsOnce(c: Contract): bool = c.postStops == (if (c.hasEnded) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def endIsTold(c: Contract): bool = and {
    c.parentTold == c.hasEnded,
    c.told == c.ended,
  }

  // fraktor-added: the end of one actor never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    handOverStopsAtPanic(c),
    noPanicIsAnError(c),
    postStopRunsOnce(c),
    endIsTold(c),
    systemGoesOn(c),
  }
}

module typed_leftover_drop_boundary {
  import typed_leftover_drop_rules.*

  // fraktor-added: the containers of the target.
  pure val OWN: Set[Holder] = Set(Mailbox, Stash, Adapters, Timers)

  // fraktor-added: the containers of the other owners.
  pure val APART: Set[Holder] = Set(Unconfirmed, Undelivered, Assigned, Unassigned, Storing, Backoff, Group, Effector, Guardian)

  // fraktor-added: the target runs from the start of the model.
  type Progress = Running | Ended

  // fraktor-added: the target, the other owners, and what the system has shown of them.
  type State = {
    progress: Progress,
    held: Set[Holder],
    waiting: Set[Holder],
    ended: Set[Holder],
    gone: Set[Holder],
    cutShort: Set[Holder],
    errors: int,
    deadLetters: int,
    postStops: int,
    parentTold: bool,
    told: Set[Holder],
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: a target that keeps nothing, and no other owner.
  pure val initial: State = {
    progress: Running,
    held: Set(),
    waiting: Set(),
    ended: Set(),
    gone: Set(),
    cutShort: Set(),
    errors: 0,
    deadLetters: 0,
    postStops: 0,
    parentTold: false,
    told: Set(),
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    hasEnded: s.progress == Ended,
    held: s.held,
    waiting: s.waiting,
    ended: s.ended,
    gone: s.gone,
    cutShort: s.cutShort,
    errors: s.errors,
    deadLetters: s.deadLetters,
    postStops: s.postStops,
    parentTold: s.parentTold,
    told: s.told,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // The hand-over of the mailbox (`Mailbox.scala:422-428`) comes last. One message that does not
  // panic stands before each of the two that do, so one reaches the dead letters.
  pure def targetEnded(s: State): State = {
    ...s,
    progress: Ended,
    gone: s.gone.union(s.held),
    deadLetters: s.deadLetters + (if (s.held.contains(Mailbox)) 1 else 0),
    postStops: s.postStops + 1,
    parentTold: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // The behavior of the owner goes with the actor, and the container goes with the behavior.
  pure def ownerEnded(s: State, holder: Holder): State = {
    ...s,
    waiting: s.waiting.exclude(Set(holder)),
    ended: s.ended.union(Set(holder)),
    gone: s.gone.union(Set(holder)),
    told: s.told.union(Set(holder)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98
  pure def cleared(s: State): State = {
    ...s,
    held: s.held.exclude(Set(Stash)),
    gone: s.gone.union(Set(Stash)),
  }

  // fraktor-added: the target runs and keeps values in `holder` alone, and nothing else has happened.
  pure def runsWithOnly(s: State, holder: Holder): bool =
    s.progress == Running and s.held == Set(holder) and s.gone == Set()

  // fraktor-added: the target runs and keeps nothing, and no other owner has started.
  pure def isFresh(s: State): bool = s == initial

  // fraktor-added: a target that keeps nothing.
  action init: bool = state' = initial

  // fraktor-added: the target gets two values to keep in `holder`, once in its life.
  action holdIn(holder: Holder): bool = all {
    state.progress == Running,
    not(state.held.contains(holder)),
    not(state.gone.contains(holder)),
    state' = { ...state, held: state.held.union(Set(holder)) },
  }

  // fraktor-added: the target gets values to keep in any container.
  action hold: bool = {
    nondet holder = OWN.oneOf()
    holdIn(holder)
  }

  // fraktor-added: the owner of `holder` starts and gets two values to keep, once in a walk.
  action startWith(holder: Holder): bool = all {
    not(state.waiting.contains(holder)),
    not(state.ended.contains(holder)),
    state' = { ...state, waiting: state.waiting.union(Set(holder)) },
  }

  // fraktor-added: any other owner starts.
  action startOwner: bool = {
    nondet holder = APART.oneOf()
    startWith(holder)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:93-98
  action clear: bool = all {
    state.progress == Running,
    state.held.contains(Stash),
    state' = cleared(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action end: bool = all {
    state.progress == Running,
    state' = targetEnded(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action endOf(holder: Holder): bool = all {
    state.waiting.contains(holder),
    state' = ownerEnded(state, holder),
  }

  // fraktor-added: any other owner that has started comes to its end.
  action endOwner: bool = {
    nondet holder = APART.oneOf()
    endOf(holder)
  }

  // fraktor-added: stutters once an actor has ended.
  action rest: bool = all {
    state.progress == Ended or state.ended != Set(),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { hold, startOwner, clear, end, endOwner, rest }

  // fraktor-added: the target gets values for one of `holders` as the first step of a walk.
  action holdFirst(holders: Set[Holder]): bool = {
    nondet holder = holders.oneOf()
    all {
      isFresh(state),
      holdIn(holder),
    }
  }

  // fraktor-added: any other owner starts as the first step of a walk.
  action startFirst: bool = all {
    isFresh(state),
    startOwner,
  }

  // fraktor-added: negative control, the second panic of one container ends the process (#3899).
  action mutantSecondPanicAborts: bool = all {
    runsWithOnly(state, Stash),
    state' = { ...targetEnded(state), parentTold: false, othersRun: false },
  }

  // fraktor-added: negative control, the values behind the first panic are never dropped.
  action mutantPanicLeavesRest: bool = all {
    runsWithOnly(state, Adapters),
    state' = { ...targetEnded(state), gone: Set(), cutShort: Set(Adapters) },
  }

  // fraktor-added: negative control, messages behind a panic still reach the dead letters.
  action mutantHandOverGoesOn: bool = all {
    runsWithOnly(state, Mailbox),
    state' = { ...targetEnded(state), deadLetters: VALUES },
  }

  // fraktor-added: negative control, every panic of the mailbox is published as an `Error`.
  action mutantEveryPanicIsAnError: bool = all {
    runsWithOnly(state, Mailbox),
    state' = { ...targetEnded(state), errors: VALUES },
  }

  // fraktor-added: negative control, a message of a timer takes the place of `PostStop`.
  action mutantTimersReplacePostStop: bool = all {
    runsWithOnly(state, Timers),
    state' = { ...targetEnded(state), errors: 1, postStops: 0 },
  }

  // fraktor-added: negative control, clearing a buffer fails the actor.
  action mutantClearFailsActor: bool = all {
    runsWithOnly(state, Stash),
    state' = { ...cleared(state), progress: Ended, errors: 1, postStops: 1, parentTold: true },
  }

  // fraktor-added: negative control for each other owner, its second panic ends the process.
  action mutantOwnerAborts: bool = {
    nondet holder = APART.oneOf()
    all {
      state.waiting.contains(holder),
      state' = { ...ownerEnded(state, holder), told: Set(), othersRun: false },
    }
  }

  // fraktor-added: negative control for each other owner, it leaves the values behind the first panic.
  action mutantOwnerLeavesRest: bool = {
    nondet holder = APART.oneOf()
    all {
      state.waiting.contains(holder),
      state' = { ...ownerEnded(state, holder), gone: Set(), cutShort: Set(holder) },
    }
  }

  // fraktor-added: negative control for each other owner, the panic is published as an `Error`.
  action mutantOwnerPublishesError: bool = {
    nondet holder = APART.oneOf()
    all {
      state.waiting.contains(holder),
      state' = { ...ownerEnded(state, holder), errors: 1 },
    }
  }

  // fraktor-added: walks of a stash buffer that may take `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { holdFirst(Set(Stash)), mutantSecondPanicAborts, rest }

  // fraktor-added: walks of message adapters that may take `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { holdFirst(Set(Adapters)), mutantPanicLeavesRest, rest }

  // fraktor-added: walks of a mailbox that may take `mutantHandOverGoesOn`.
  action mutantStepHandOverGoesOn: bool = any { holdFirst(Set(Mailbox)), mutantHandOverGoesOn, rest }

  // fraktor-added: walks of a mailbox that may take `mutantEveryPanicIsAnError`.
  action mutantStepEveryPanicIsAnError: bool = any { holdFirst(Set(Mailbox)), mutantEveryPanicIsAnError, rest }

  // fraktor-added: walks of timers that may take `mutantTimersReplacePostStop`.
  action mutantStepTimersReplacePostStop: bool = any { holdFirst(Set(Timers)), mutantTimersReplacePostStop, rest }

  // fraktor-added: walks of a stash buffer that may take `mutantClearFailsActor`.
  action mutantStepClearFailsActor: bool = any { holdFirst(Set(Stash)), mutantClearFailsActor, rest }

  // fraktor-added: walks of one other owner that may take `mutantOwnerAborts`.
  action mutantStepOwnerAborts: bool = any { startFirst, mutantOwnerAborts, rest }

  // fraktor-added: walks of one other owner that may take `mutantOwnerLeavesRest`.
  action mutantStepOwnerLeavesRest: bool = any { startFirst, mutantOwnerLeavesRest, rest }

  // fraktor-added: walks of one other owner that may take `mutantOwnerPublishesError`.
  action mutantStepOwnerPublishesError: bool = any { startFirst, mutantOwnerPublishesError, rest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.waiting.forall(h => not(state.ended.contains(h))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  run mailboxStopsHandOverAtPanicTest = init
    .then(holdIn(Mailbox))
    .then(end)
    .expect(state.gone == Set(Mailbox) and state.deadLetters == 1 and state.errors == 0)
    .expect(state.parentTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // The target keeps values in all of its containers, and then each other owner ends as well.
  run endDropsEveryContainerTest = init
    .then(holdIn(Mailbox))
    .then(holdIn(Stash))
    .then(holdIn(Adapters))
    .then(holdIn(Timers))
    .then(end)
    .expect(state.gone == OWN and state.postStops == 1 and state.parentTold and invariant)
    .then(startWith(Unconfirmed)).then(endOf(Unconfirmed))
    .then(startWith(Undelivered)).then(endOf(Undelivered))
    .then(startWith(Assigned)).then(endOf(Assigned))
    .then(startWith(Unassigned)).then(endOf(Unassigned))
    .then(startWith(Storing)).then(endOf(Storing))
    .then(startWith(Backoff)).then(endOf(Backoff))
    .then(startWith(Group)).then(endOf(Group))
    .then(startWith(Effector)).then(endOf(Effector))
    .then(startWith(Guardian)).then(endOf(Guardian))
    .expect(state.gone == OWN.union(APART) and state.told == APART)
    .expect(state.errors == 0 and state.deadLetters == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashBufferSpec.scala:221
  run clearedBufferKeepsActorRunningTest = init
    .then(holdIn(Stash))
    .then(clear)
    .expect(state.gone == Set(Stash) and state.progress == Running and invariant)
    .then(end)
    .expect(state.gone == Set(Stash) and state.parentTold and invariant)

  // fraktor-added: an owner that waits drops nothing as another one and the target end.
  run waitingOwnerKeepsItsValuesTest = init
    .then(startWith(Backoff))
    .then(startWith(Undelivered))
    .then(endOf(Undelivered))
    .then(end)
    .expect(state.waiting == Set(Backoff) and state.gone == Set(Undelivered) and invariant)

  // fraktor-added: negative control breaks `endIsTold` and `systemGoesOn`.
  run mutantSecondPanicAbortsTest = init
    .then(holdIn(Stash))
    .then(mutantSecondPanicAborts)
    .expect(not(endIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantPanicLeavesRestTest = init
    .then(holdIn(Adapters))
    .then(mutantPanicLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handOverStopsAtPanic`.
  run mutantHandOverGoesOnTest = init
    .then(holdIn(Mailbox))
    .then(mutantHandOverGoesOn)
    .expect(not(handOverStopsAtPanic(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicIsAnError` for the mailbox.
  run mutantEveryPanicIsAnErrorTest = init
    .then(holdIn(Mailbox))
    .then(mutantEveryPanicIsAnError)
    .expect(not(noPanicIsAnError(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `postStopRunsOnce`.
  run mutantTimersReplacePostStopTest = init
    .then(holdIn(Timers))
    .then(mutantTimersReplacePostStop)
    .expect(not(postStopRunsOnce(view(state))) and not(noPanicIsAnError(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicIsAnError` for a cleared buffer.
  run mutantClearFailsActorTest = init
    .then(holdIn(Stash))
    .then(mutantClearFailsActor)
    .expect(not(noPanicIsAnError(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `endIsTold` and `systemGoesOn` for any other owner.
  run mutantOwnerAbortsTest = init
    .then(startFirst)
    .then(mutantOwnerAborts)
    .expect(not(endIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind` for any other owner.
  run mutantOwnerLeavesRestTest = init
    .then(startFirst)
    .then(mutantOwnerLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicIsAnError` for any other owner.
  run mutantOwnerPublishesErrorTest = init
    .then(startFirst)
    .then(mutantOwnerPublishesError)
    .expect(not(noPanicIsAnError(view(state))) and not(invariant))
}
