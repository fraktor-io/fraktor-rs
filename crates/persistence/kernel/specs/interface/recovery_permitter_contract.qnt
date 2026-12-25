// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// What persistent actors that share one recovery limit show to a user (#2488):
// which of them recover, in which order the others follow, and when they handle commands.
//
// Pekko v2.0.0 source:
//   persistence/src/main/resources/reference.conf
//     13-18      max-concurrent-recoveries: actors above the limit wait until others have completed
//   persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala
//     225-228    one permitter for the whole actor system
//   persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala
//     56-65      a request is granted below the limit and queued at the limit
//     70-76      a terminated waiter leaves the queue; a terminated holder returns its permit
//     78-86      a return unwatches the actor and grants the first waiter
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     263-277    the actor requests a permit when it starts, before it loads the snapshot
//     303-306    a restarted actor requests a new permit
//     611-624    commands are stashed while the actor waits; the grant starts the recovery
//     723-728    a snapshot timeout stops the actor and returns the permit
//     788-804    RecoverySuccess unstashes the commands and returns the permit
//     805-817    a replay failure or timeout stops the actor and returns the permit
//     825-829    an exception from RecoveryCompleted returns the permit and reaches the supervisor
//   persistence/src/test/scala/org/apache/pekko/persistence/RecoveryPermitterSpec.scala
//     98-237     the limit, the order, stops of a waiter and of a holder, failures of RecoveryCompleted
//
// The limit here is 2, not the default of 50. The number of used permits is no part of the
// observation: a permit that is lost or returned twice shows as an actor that recovers too late or
// too early. The contract leaves out the restart of an actor that still waits, by its supervisor or
// because its stash overflows: Pekko then queues a second request next to the first one.
// persistence_recovery_permitter_contract.qnt states the protocol between the permitter and any
// requester. This one states what follows from it for persistent actors.
//
// `quint verify` proves `invariant` by induction, for walks of any length
// (`recovery_permitter_induction`, below).
module recovery_permitter_contract {
  type Action =
    | Init
    | Start({ actor: int })
    | SendCommand({ actor: int })
    | CompleteRecovery({ actor: int })
    | FailRecovery({ actor: int })
    | TimeOutRecovery({ actor: int })
    | RestartFromRecoveryCompleted({ actor: int })
    | RestartRunning({ actor: int })
    | Stop({ actor: int })

  pure val MAX_CONCURRENT_RECOVERIES: int = 2
  pure val ACTORS: Set[int] = Set(1, 2, 3, 4)

  type Observation = {
    // Idle, Waiting, Recovering, Running or Stopped.
    phases: int -> str,
    // The actors that have handled their command.
    handled: Set[int],
  }

  type State = {
    observed: Observation,
    // The actors whose requests the permitter has not granted.
    queue: Set[int],
    // The number of the last request of each actor.
    requests: int -> int,
    lastRequest: int,
    // The actors with a command that waits for the end of the recovery.
    stashed: Set[int],
  }

  var state: State
  var lastAction: Action

  pure def inPhase(s: State, phase: str): Set[int] =
    ACTORS.filter(a => s.observed.phases.get(a) == phase)

  pure def enter(s: State, actor: int, phase: str): State =
    { ...s, observed: { ...s.observed, phases: s.observed.phases.set(actor, phase) } }

  pure def requestPermit(s: State, actor: int): State = {
    val number = s.lastRequest + 1
    val asked = { ...s, requests: s.requests.set(actor, number), lastRequest: number }
    if (inPhase(s, "Recovering").size() < MAX_CONCURRENT_RECOVERIES)
      enter(asked, actor, "Recovering")
    else
      { ...enter(asked, actor, "Waiting"), queue: s.queue.union(Set(actor)) }
  }

  pure def leaveQueue(s: State, actor: int): State =
    { ...s, queue: s.queue.exclude(Set(actor)) }

  // A permit came back: the longest waiting actor takes it.
  pure def grantFirst(s: State): State = {
    val first = s.queue.filter(a => s.queue.forall(b => s.requests.get(a) <= s.requests.get(b)))
    {
      ...s,
      observed: {
        ...s.observed,
        phases: ACTORS.mapBy(a => if (first.contains(a)) "Recovering" else s.observed.phases.get(a)),
      },
      queue: s.queue.exclude(first),
    }
  }

  pure def dropCommand(s: State, actor: int): State =
    { ...s, stashed: s.stashed.exclude(Set(actor)) }

  pure def handleStash(s: State, actor: int): State =
    dropCommand(
      { ...s, observed: { ...s.observed, handled: s.observed.handled.union(s.stashed.intersect(Set(actor))) } },
      actor
    )

  pure def completed(s: State, actor: int): State =
    grantFirst(handleStash(enter(s, actor, "Running"), actor))

  pure def stopped(s: State, actor: int): State = {
    val after = dropCommand(enter(s, actor, "Stopped"), actor)
    if (s.observed.phases.get(actor) == "Waiting") leaveQueue(after, actor)
    else if (s.observed.phases.get(actor) == "Recovering") grantFirst(after)
    else after
  }

  pure def fresh: State = {
    observed: { phases: ACTORS.mapBy(_ => "Idle"), handled: Set() },
    queue: Set(),
    requests: ACTORS.mapBy(_ => 0),
    lastRequest: 0,
    stashed: Set(),
  }

  action init = all {
    state' = fresh,
    lastAction' = Init,
  }

  action start(actor: int): bool = all {
    state.observed.phases.get(actor) == "Idle",
    state' = requestPermit(state, actor),
    lastAction' = Start({ actor: actor }),
  }

  // Each actor gets at most one command.
  action sendCommand(actor: int): bool = all {
    Set("Waiting", "Recovering", "Running").contains(state.observed.phases.get(actor)),
    not(state.stashed.union(state.observed.handled).contains(actor)),
    val arrived = { ...state, stashed: state.stashed.union(Set(actor)) }
    state' = if (state.observed.phases.get(actor) == "Running") handleStash(arrived, actor) else arrived,
    lastAction' = SendCommand({ actor: actor }),
  }

  action completeRecovery(actor: int): bool = all {
    state.observed.phases.get(actor) == "Recovering",
    state' = completed(state, actor),
    lastAction' = CompleteRecovery({ actor: actor }),
  }

  action failRecovery(actor: int): bool = all {
    state.observed.phases.get(actor) == "Recovering",
    state' = stopped(state, actor),
    lastAction' = FailRecovery({ actor: actor }),
  }

  action timeOutRecovery(actor: int): bool = all {
    state.observed.phases.get(actor) == "Recovering",
    state' = stopped(state, actor),
    lastAction' = TimeOutRecovery({ actor: actor }),
  }

  // The permit returns before the restarted actor asks again, so a waiter goes first.
  // A stashed command stays with the actor.
  action restartFromRecoveryCompleted(actor: int): bool = all {
    state.observed.phases.get(actor) == "Recovering",
    state' = requestPermit(grantFirst(enter(state, actor, "Idle")), actor),
    lastAction' = RestartFromRecoveryCompleted({ actor: actor }),
  }

  action restartRunning(actor: int): bool = all {
    state.observed.phases.get(actor) == "Running",
    state' = requestPermit(enter(state, actor, "Idle"), actor),
    lastAction' = RestartRunning({ actor: actor }),
  }

  action stop(actor: int): bool = all {
    Set("Waiting", "Recovering", "Running").contains(state.observed.phases.get(actor)),
    state' = stopped(state, actor),
    lastAction' = Stop({ actor: actor }),
  }

  action step = {
    nondet actor = oneOf(ACTORS)
    any {
      start(actor),
      sendCommand(actor),
      completeRecovery(actor),
      failRecovery(actor),
      timeOutRecovery(actor),
      restartFromRecoveryCompleted(actor),
      restartRunning(actor),
      stop(actor),
    }
  }

  val waiting = inPhase(state, "Waiting")
  val recovering = inPhase(state, "Recovering")

  val withinTheLimit = recovering.size() <= MAX_CONCURRENT_RECOVERIES

  // A lost permit, or one granted to a stopped waiter, leaves an actor waiting below the limit.
  val noPermitIsLost = waiting.size() > 0 implies recovering.size() == MAX_CONCURRENT_RECOVERIES

  // Nobody recovers who asked after an actor that still waits.
  val inTheOrderOfTheRequests =
    recovering.forall(r => waiting.forall(w => state.requests.get(r) < state.requests.get(w)))

  // A stopped actor is no longer in the queue.
  val queueIsTheWaiters = state.queue == waiting

  val onlyLiveActorsStash = state.stashed.subseteq(waiting.union(recovering))

  val invariant = and {
    withinTheLimit,
    noPermitIsLost,
    inTheOrderOfTheRequests,
    queueIsTheWaiters,
    onlyLiveActorsStash,
  }

  // RecoveryPermitterSpec.scala:99-119
  run waitersFollowInOrderTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .expect(recovering == Set(1, 2) and waiting == Set(3, 4))
      .then(completeRecovery(2))
      .expect(recovering == Set(1, 3) and waiting == Set(4))
      .then(failRecovery(1))
      .expect(recovering == Set(3, 4))
      .then(timeOutRecovery(3))
      .then(completeRecovery(4))
      .expect(recovering == Set() and inPhase(state, "Running") == Set(2, 4) and invariant)

  // RecoveryPermitterSpec.scala:129-146
  run commandWaitsForTheRecoveryTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .then(sendCommand(3))
      .then(sendCommand(1))
      .expect(state.observed.handled == Set())
      .then(completeRecovery(1))
      .expect(state.observed.handled == Set(1) and recovering == Set(2, 3))
      .then(completeRecovery(3))
      .expect(state.observed.handled == Set(1, 3) and invariant)

  // RecoveryPermitterSpec.scala:148-172
  run stoppedWaiterTakesNoPermitTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .then(stop(3))
      .expect(recovering == Set(1, 2) and waiting == Set(4))
      .then(completeRecovery(1))
      .expect(recovering == Set(2, 4) and invariant)

  // RecoveryPermitterSpec.scala:174-191
  run stoppedHolderReturnsItsPermitTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .then(stop(1))
      .expect(recovering == Set(2, 3) and waiting == Set(4) and invariant)

  // RecoveryPermitterSpec.scala:210-236
  run restartFromRecoveryCompletedGoesBehindTheWaitersTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .then(restartFromRecoveryCompleted(1))
      .expect(recovering == Set(2, 3) and waiting == Set(1, 4))
      .then(completeRecovery(2))
      .expect(recovering == Set(3, 4) and waiting == Set(1))
      .then(completeRecovery(3))
      .expect(recovering == Set(1, 4) and invariant)

  // A permit that came back once does not come back again when its actor stops or restarts.
  run permitReturnsOnlyOnceTest =
    init
      .then(start(1))
      .then(start(2))
      .then(start(3))
      .then(start(4))
      .then(completeRecovery(1))
      .expect(recovering == Set(2, 3) and waiting == Set(4))
      .then(stop(1))
      .expect(recovering == Set(2, 3) and waiting == Set(4))
      .then(completeRecovery(2))
      .expect(recovering == Set(3, 4))
      .then(restartRunning(2))
      .expect(recovering == Set(3, 4) and waiting == Set(2) and invariant)
}

// The proof by induction, for walks of any length. A trace starts with the first state of the
// contract, or in any state in which `inductive` holds, and from there it takes one step.
module recovery_permitter_induction {
  import recovery_permitter_contract as limit

  pure val PHASES = Set("Idle", "Waiting", "Recovering", "Running", "Stopped")

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  // What the invariants need from the state before a step: the next number is above those of all
  // open requests, and no two waiters have the same one.
  val numbersFit = {
    val requests = limit::state.requests
    val waiting = limit::waiting
    all {
      waiting.union(limit::recovering).forall(a => requests.get(a) <= limit::state.lastRequest),
      waiting.forall(a => waiting.forall(b => requests.get(a) == requests.get(b) implies a == b)),
    }
  }

  val inductive = numbersFit and limit::invariant

  // Any state. `step` goes on from those that keep `inductive` only, which leaves one queue for
  // each choice of phases. The numbers have no bound.
  //
  // The numbers grow with the actors. That loses no case: the contract names no actor outside its
  // runs, so its actions and invariants treat all actors alike, and every state is one of these with
  // the actors renamed. The step still takes any actor. An action or an invariant that names an actor
  // would need this order to go. The order saves the checker the 24 ways to sort the requests.
  action anywhere = {
    nondet phases = limit::ACTORS.setOfMaps(PHASES).oneOf()
    nondet handled = limit::ACTORS.powerset().oneOf()
    nondet stashed = limit::ACTORS.powerset().oneOf()
    nondet first = Int.oneOf()
    nondet second = Int.oneOf()
    nondet third = Int.oneOf()
    nondet fourth = Int.oneOf()
    nondet lastRequest = Int.oneOf()
    all {
      first <= second,
      second <= third,
      third <= fourth,
      limit::state' = {
        observed: { phases: phases, handled: handled },
        queue: limit::ACTORS.filter(a => phases.get(a) == "Waiting"),
        requests: limit::ACTORS.mapBy(a =>
          if (a == 1) first else if (a == 2) second else if (a == 3) third else fourth),
        lastRequest: lastRequest,
        stashed: stashed,
      },
      limit::lastAction' = limit::Init,
    }
  }

  action init = any {
    all { isAnywhere' = false, limit::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, inductive, isAnywhere' = false, limit::step }

  // `isAnywhere or inductive`. The checker takes the parts of a `forall` one by one, which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => inductive)
}
