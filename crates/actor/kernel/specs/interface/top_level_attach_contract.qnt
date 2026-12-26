// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Models one top-level actor that ActorSystem.actorOf attaches below /user
// (Pekko v2.0.0 ActorSystem.scala:944-958, dungeon/Children.scala:63-66).
// The handle returns at once and the actor waits unstarted, keeping what it
// is sent (RepointableActorRef.scala:95-104). The user guardian starts it
// when it takes the Supervise in its turn (ActorCell.scala:730-733). A
// mailbox queue that throws fails the actor's initialization there instead
// of refusing the actorOf: the guardian logs the ActorInitializationException
// once and stops the actor (RepointableActorRef.scala:112-121,
// dungeon/Dispatch.scala:117-125). A pool creates its routees when the
// guardian starts its head (routing/RoutedActorCell.scala:114-128), outside
// that catchFailures, so a refused routee fails the guardian itself and the
// root guardian shuts the system down (ActorRefProvider.scala:525-529).
// That pool stays an UnstartedCell (RepointableActorRef.scala:112-135): the
// guardian does not wait for it when it stops it (dungeon/Children.scala:132-146),
// and `Terminate` only queues in it (RepointableActorRef.scala:292-304). So what it
// was sent stays in it, and nothing goes to dead letters (#3039).
// The queue the actor's own mailbox type names is built in that turn too,
// by newCell, and what was kept moves into it (UnstartedCell.replaceWith,
// RepointableActorRef.scala:211-238); `queueBuilt` counts those builds for
// an actor that is not a pool.
// systemActorOf attaches the actor below /system in the same way
// (ActorSystem.scala:941-942), so the system guardian's turn behaves alike;
// the `attachSystem*` actions name that entry for the replay. Synchronous
// actorOf refusals — invalid actor names (ActorSystemSpec.scala:138,155,163,
// Children.scala:268-276), duplicate names (ChildrenContainer.scala:145-148),
// and terminating/terminated system state (ActorSystemSpec.scala:303-330,
// Children.scala:305-307) — reject the call before attaching without building
// a queue or altering the existing actor.

module top_level_attach {
  type Phase = Detached | Refused | Waiting | Running | Failed | Down
  type SystemState = SystemRunning | SystemTerminating | SystemTerminated
  type ActorName = ValidName | InvalidName
  type Rejection = NoRejection | InvalidActorName | DuplicateActorName | SystemShuttingDown
  type Mode =
    | Fixed
    | RefuseQueue
    | SkipInitFailure
    | RefusePool
    | BuildAtAttach
    | AcceptInvalidName
    | AcceptDuplicateName
    | AcceptWhileTerminating
    | ReleaseHeld
  type Observation = {
    returned: bool,
    started: int,
    initFailures: int,
    terminated: bool,
    delivered: List[int],
    deadLetters: List[int],
    systemDown: bool,
    queueBuilt: int,
  }
  type AttachAttempt = {
    attempted: bool,
    name: ActorName,
    duplicate: bool,
    duringShutdown: bool,
    accepted: bool,
    rejection: Rejection,
  }

  var phase: Phase
  var queueFails: bool
  var routeeRefused: bool
  var pooled: bool
  var pending: List[int]
  var obs: Observation
  var systemState: SystemState
  var shutdownRequested: bool
  var lastAttempt: AttachAttempt

  pure val idle: Observation =
    {
      returned: false, started: 0, initFailures: 0, terminated: false, delivered: [], deadLetters: [], systemDown: false,
      queueBuilt: 0,
    }

  pure val noAttempt: AttachAttempt =
    {
      attempted: false, name: ValidName, duplicate: false, duringShutdown: false, accepted: false,
      rejection: NoRejection,
    }

  pure def expectedRejection(name: ActorName, shuttingDown: bool, duplicate: bool): Rejection =
    if (name == InvalidName) InvalidActorName
    else if (shuttingDown) SystemShuttingDown
    else if (duplicate) DuplicateActorName
    else NoRejection

  action init = all {
    phase' = Detached,
    queueFails' = false,
    routeeRefused' = false,
    pooled' = false,
    pending' = [],
    obs' = idle,
    systemState' = SystemRunning,
    shutdownRequested' = false,
    lastAttempt' = noAttempt,
  }

  // The caller attaches the actor; `fails` says whether its queue throws.
  action attachUsing(fails: bool, mode: Mode): bool = all {
    phase == Detached,
    systemState == SystemRunning,
    queueFails' = fails,
    routeeRefused' = false,
    pooled' = false,
    pending' = pending,
    systemState' = systemState,
    shutdownRequested' = shutdownRequested,
    if (fails and mode == RefuseQueue) all {
      phase' = Refused,
      obs' = { ...obs, queueBuilt: 1 },
      lastAttempt' = {
        attempted: true, name: ValidName, duplicate: false, duringShutdown: false, accepted: false,
        rejection: NoRejection,
      },
    } else all {
      phase' = Waiting,
      obs' = { ...obs, returned: true, queueBuilt: if (mode == BuildAtAttach) 1 else 0 },
      lastAttempt' = {
        attempted: true, name: ValidName, duplicate: false, duringShutdown: false, accepted: true,
        rejection: NoRejection,
      },
    },
  }

  action attachWith(fails: bool): bool = attachUsing(fails, Fixed)

  // systemActorOf attaches the actor below /system.
  action attachSystemUsing(fails: bool, mode: Mode): bool = attachUsing(fails, mode)

  action attachSystemWith(fails: bool): bool = attachSystemUsing(fails, Fixed)

  // The caller attaches a pool of one routee; `refused` says whether the
  // deployment for the routee's path is refused.
  action attachPoolUsing(refused: bool, mode: Mode): bool = all {
    phase == Detached,
    systemState == SystemRunning,
    queueFails' = false,
    routeeRefused' = refused,
    pooled' = true,
    pending' = pending,
    systemState' = systemState,
    shutdownRequested' = shutdownRequested,
    if (refused and mode == RefusePool) all {
      phase' = Refused,
      obs' = obs,
      lastAttempt' = {
        attempted: true, name: ValidName, duplicate: false, duringShutdown: false, accepted: false,
        rejection: NoRejection,
      },
    } else all {
      phase' = Waiting,
      obs' = { ...obs, returned: true },
      lastAttempt' = {
        attempted: true, name: ValidName, duplicate: false, duringShutdown: false, accepted: true,
        rejection: NoRejection,
      },
    },
  }

  action attachPoolWith(refused: bool): bool = attachPoolUsing(refused, Fixed)

  // systemActorOf attaches a pool of one routee below /system.
  action attachSystemPoolUsing(refused: bool, mode: Mode): bool = attachPoolUsing(refused, mode)

  action attachSystemPoolWith(refused: bool): bool = attachSystemPoolUsing(refused, Fixed)

  // Synchronous actorOf refusal for invalid name, terminating/terminated
  // system, or duplicate name (evaluated in Pekko's Children.attachChild order).
  action attemptRefusedAttachUsing(name: ActorName, mode: Mode): bool = {
    val isDuplicate = Set(Waiting, Running).contains(phase)
    val isShuttingDown = systemState != SystemRunning
    val reason = expectedRejection(name, isShuttingDown, isDuplicate)
    val leaked =
      (reason == InvalidActorName and mode == AcceptInvalidName)
        or (reason == SystemShuttingDown and mode == AcceptWhileTerminating)
        or (reason == DuplicateActorName and mode == AcceptDuplicateName)
    all {
      reason != NoRejection,
      phase' = phase,
      queueFails' = queueFails,
      routeeRefused' = routeeRefused,
      pooled' = pooled,
      pending' = pending,
      obs' = obs,
      systemState' = systemState,
      shutdownRequested' = shutdownRequested,
      lastAttempt' = {
        attempted: true,
        name: name,
        duplicate: isDuplicate,
        duringShutdown: isShuttingDown,
        accepted: leaked,
        rejection: if (leaked) NoRejection else reason,
      },
    }
  }

  action attemptRefusedAttach = {
    nondet name = Set(ValidName, InvalidName).oneOf()
    attemptRefusedAttachUsing(name, Fixed)
  }

  // ActorSystem.terminate() initiates shutdown; once terminating, actorOf is
  // denied until and after termination completes.
  action beginShutdown: bool = all {
    systemState == SystemRunning,
    phase' = phase,
    queueFails' = queueFails,
    routeeRefused' = routeeRefused,
    pooled' = pooled,
    pending' = pending,
    obs' = obs,
    systemState' = SystemTerminating,
    shutdownRequested' = true,
    lastAttempt' = lastAttempt,
  }

  action completeShutdown: bool = all {
    systemState == SystemTerminating,
    phase' = if (Set(Waiting, Running).contains(phase)) Down else phase,
    queueFails' = queueFails,
    routeeRefused' = routeeRefused,
    pooled' = pooled,
    // The guardian takes the Supervise before the Terminate, so a refused pool never starts.
    pending' = if (routeeRefused) pending else [],
    obs' = if (routeeRefused)
      { ...obs, terminated: true, systemDown: true }
    else if (Set(Waiting, Running).contains(phase))
      { ...obs, terminated: true, systemDown: true, deadLetters: obs.deadLetters.concat(pending) }
    else
      { ...obs, systemDown: true, deadLetters: obs.deadLetters.concat(pending) },
    systemState' = SystemTerminated,
    shutdownRequested' = shutdownRequested,
    lastAttempt' = lastAttempt,
  }

  action attach = {
    nondet fails = Set(false, true).oneOf()
    nondet pool = Set(false, true).oneOf()
    nondet below = Set("user", "system").oneOf()
    if (below == "system") {
      if (pool) attachSystemPoolWith(fails) else attachSystemWith(fails)
    } else {
      if (pool) attachPoolWith(fails) else attachWith(fails)
    }
  }

  // The caller sends the next message. A live actor keeps it until the
  // system is driven; a stopped one sends it to dead letters at once.
  val nextMessage = pending.length() + obs.delivered.length() + obs.deadLetters.length() + 1

  action tell = all {
    Set(Waiting, Running, Failed).contains(phase),
    nextMessage <= 3,
    phase' = phase,
    queueFails' = queueFails,
    routeeRefused' = routeeRefused,
    pooled' = pooled,
    systemState' = systemState,
    shutdownRequested' = shutdownRequested,
    lastAttempt' = lastAttempt,
    if (phase == Failed) all {
      pending' = pending,
      obs' = { ...obs, deadLetters: obs.deadLetters.append(nextMessage) },
    } else all {
      pending' = pending.append(nextMessage),
      obs' = obs,
    },
  }

  // The system runs until idle: the guardian takes the Supervise, the actor
  // starts or fails its initialization, and what it holds is handled.
  action driveUsing(mode: Mode): bool = all {
    Set(Waiting, Running, Failed).contains(phase),
    queueFails' = queueFails,
    routeeRefused' = routeeRefused,
    pooled' = pooled,
    pending' = if (routeeRefused and mode != ReleaseHeld) pending else [],
    shutdownRequested' = shutdownRequested,
    lastAttempt' = lastAttempt,
    val built = if (pooled) obs.queueBuilt else 1
    match phase {
      | Waiting =>
        if (routeeRefused) all {
          phase' = Down,
          systemState' = SystemTerminated,
          obs' = { ...obs, terminated: true, systemDown: true,
                   deadLetters: if (mode == ReleaseHeld) obs.deadLetters.concat(pending) else obs.deadLetters },
        } else if (queueFails and mode != SkipInitFailure) all {
          phase' = Failed,
          systemState' = systemState,
          obs' = { ...obs, initFailures: obs.initFailures + 1, terminated: true,
                   deadLetters: obs.deadLetters.concat(pending), queueBuilt: built },
        } else all {
          phase' = Running,
          systemState' = systemState,
          obs' = { ...obs, started: obs.started + 1, delivered: obs.delivered.concat(pending), queueBuilt: built },
        }
      | Running => all {
          phase' = Running,
          systemState' = systemState,
          obs' = { ...obs, delivered: obs.delivered.concat(pending) },
        }
      | _ => all {
          phase' = Failed,
          systemState' = systemState,
          obs' = { ...obs, deadLetters: obs.deadLetters.concat(pending) },
        }
    },
  }

  action drive = driveUsing(Fixed)

  action step = any { attach, attemptRefusedAttach, beginShutdown, completeShutdown, tell, drive }

  // The attaches of the replay, one for each entry and outcome.
  action attachActor = attachWith(false)
  action attachFailingActor = attachWith(true)
  action attachPool = attachPoolWith(false)
  action attachRefusedPool = attachPoolWith(true)
  action attachSystemActor = attachSystemWith(false)
  action attachFailingSystemActor = attachSystemWith(true)
  action attachSystemPool = attachSystemPoolWith(false)
  action attachRefusedSystemPool = attachSystemPoolWith(true)

  // The walks of the replay: an attach, then messages and turns of the system.
  action walkActor = any { attachActor, tell, drive }
  action walkFailingActor = any { attachFailingActor, tell, drive }
  action walkPool = any { attachPool, tell, drive }
  action walkRefusedPool = any { attachRefusedPool, tell, drive }
  action walkSystemActor = any { attachSystemActor, tell, drive }
  action walkFailingSystemActor = any { attachFailingSystemActor, tell, drive }
  action walkSystemPool = any { attachSystemPool, tell, drive }
  action walkRefusedSystemPool = any { attachRefusedSystemPool, tell, drive }

  // The caller terminates the system before the guardian has taken the pool's Supervise.
  action walkTerminatedRefusedPool = any { attachRefusedPool, tell, beginShutdown, completeShutdown }
  action walkTerminatedRefusedSystemPool = any { attachRefusedSystemPool, tell, beginShutdown, completeShutdown }

  // The broken versions that the replay has to tell from the system.
  action mutantRefusesQueue = attachUsing(true, RefuseQueue)
  action mutantRefusesSystemQueue = attachSystemUsing(true, RefuseQueue)
  action mutantRefusesPool = attachPoolUsing(true, RefusePool)
  action mutantBuildsAtAttach = attachUsing(false, BuildAtAttach)
  action mutantReleasesHeld = driveUsing(ReleaseHeld)
  action walkReleasedPool = any { attachRefusedPool, tell, mutantReleasesHeld }
  action walkReleasedSystemPool = any { attachRefusedSystemPool, tell, mutantReleasesHeld }

  val waitsForTheGuardian = phase == Waiting implies (obs.started == 0 and obs.delivered == [] and obs.deadLetters == [])

  val queueFailureFailsInitialization = queueFails implies all {
    obs.returned,
    obs.started == 0,
    obs.delivered == [],
    phase == Waiting or (obs.initFailures == 1 and obs.terminated) or (shutdownRequested and obs.terminated),
  }

  val routeeRefusalFailsTheGuardian = routeeRefused implies all {
    obs.returned,
    obs.started == 0,
    obs.delivered == [],
    obs.deadLetters == [],
    obs.initFailures == 0,
    phase == Waiting or (obs.systemDown and obs.terminated),
  }

  val onlyARefusedRouteeStopsTheSystem = (obs.systemDown and not(shutdownRequested)) implies routeeRefused

  val healthyActorStartsOnce = not(queueFails or routeeRefused) implies all {
    obs.initFailures == 0,
    not(shutdownRequested) implies not(obs.terminated),
    if (phase == Running) obs.started == 1
    else if (phase == Down) obs.started <= 1
    else obs.started == 0,
  }

  val keepsTheOrder = {
    val handled = obs.delivered.concat(obs.deadLetters)
    handled.indices().forall(i => handled[i] == i + 1)
  }

  val queueBuiltInTheGuardianTurn = all {
    phase == Waiting implies obs.queueBuilt == 0,
    obs.queueBuilt <= 1,
  }

  val systemStateMatchesDown = all {
    obs.systemDown iff systemState == SystemTerminated,
    shutdownRequested implies systemState != SystemRunning,
    (phase == Down and not(routeeRefused)) implies pending == [],
  }

  val invalidActorNameIsRefused =
    (lastAttempt.attempted and lastAttempt.name == InvalidName) implies all {
      not(lastAttempt.accepted),
      lastAttempt.rejection == InvalidActorName,
    }

  val shuttingDownRefusesActorOf =
    (lastAttempt.attempted and lastAttempt.name == ValidName and lastAttempt.duringShutdown) implies all {
      not(lastAttempt.accepted),
      lastAttempt.rejection == SystemShuttingDown,
    }

  val duplicateActorNameIsRefused =
    (lastAttempt.attempted and lastAttempt.name == ValidName and not(lastAttempt.duringShutdown) and lastAttempt.duplicate) implies all {
      not(lastAttempt.accepted),
      lastAttempt.rejection == DuplicateActorName,
    }

  val invariant = all {
    queueBuiltInTheGuardianTurn,
    waitsForTheGuardian, queueFailureFailsInitialization, routeeRefusalFailsTheGuardian,
    onlyARefusedRouteeStopsTheSystem, healthyActorStartsOnce, keepsTheOrder,
    systemStateMatchesDown,
    invalidActorNameIsRefused, shuttingDownRefusesActorOf, duplicateActorNameIsRefused,
  }

  run startsInTheGuardianTurnTest =
    init.then(attachWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1])
      .then(tell)
      .then(drive).expect(invariant and obs.delivered == [1, 2])

  run queueFailureReturnsTheHandleTest =
    init.then(attachWith(true)).expect(invariant and obs.returned and obs.initFailures == 0)

  run queueIsBuiltInTheGuardianTurnTest =
    init.then(attachWith(false)).expect(invariant and obs.queueBuilt == 0)
      .then(tell).expect(invariant and obs.queueBuilt == 0)
      .then(drive).expect(invariant and obs.queueBuilt == 1 and obs.delivered == [1])

  run queueFailureFailsInitializationTest =
    init.then(attachWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.initFailures == 0)
      .then(drive).expect(invariant and obs.initFailures == 1 and obs.terminated and obs.deadLetters == [1])
      .then(tell).expect(invariant and obs.deadLetters == [1, 2])
      .then(drive).expect(invariant and obs.started == 0 and obs.deadLetters == [1, 2])

  run poolStartsInTheGuardianTurnTest =
    init.then(attachPoolWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1] and not(obs.systemDown))

  run routeeRefusalReturnsTheHandleTest =
    init.then(attachPoolWith(true)).expect(invariant and obs.returned and not(obs.systemDown))

  run routeeRefusalFailsTheGuardianTest =
    init.then(attachPoolWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and not(obs.systemDown))
      .then(drive).expect(invariant and obs.systemDown and obs.terminated and obs.started == 0
        and obs.deadLetters == [] and pending == [1])

  run systemStartsInTheGuardianTurnTest =
    init.then(attachSystemWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1])

  run systemQueueFailureReturnsTheHandleTest =
    init.then(attachSystemWith(true)).expect(invariant and obs.returned and obs.initFailures == 0)

  run systemQueueFailureFailsInitializationTest =
    init.then(attachSystemWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.initFailures == 0)
      .then(drive).expect(invariant and obs.initFailures == 1 and obs.terminated and obs.deadLetters == [1])

  run systemRouteeRefusalFailsTheGuardianTest =
    init.then(attachSystemPoolWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and not(obs.systemDown))
      .then(drive).expect(invariant and obs.systemDown and obs.terminated and obs.started == 0
        and obs.deadLetters == [] and pending == [1])

  // Positive witnesses for synchronous actorOf refusals (#1853).
  run invalidActorNameIsRefusedTest =
    init.then(attemptRefusedAttachUsing(InvalidName, Fixed))
      .expect(invariant and phase == Detached and not(obs.returned) and obs.queueBuilt == 0
        and not(lastAttempt.accepted) and lastAttempt.rejection == InvalidActorName)
      .then(attachWith(false)).expect(invariant and phase == Waiting and obs.returned)

  run duplicateActorNameIsRefusedTest =
    init.then(attachWith(false)).expect(invariant and phase == Waiting)
      .then(attemptRefusedAttachUsing(ValidName, Fixed))
      .expect(invariant and phase == Waiting and not(lastAttempt.accepted)
        and lastAttempt.rejection == DuplicateActorName)
      .then(drive).expect(invariant and phase == Running and obs.started == 1)
      .then(attemptRefusedAttachUsing(ValidName, Fixed))
      .expect(invariant and phase == Running and obs.started == 1 and not(lastAttempt.accepted)
        and lastAttempt.rejection == DuplicateActorName)

  run terminatingSystemRefusesActorOfTest =
    init.then(beginShutdown).expect(invariant and systemState == SystemTerminating)
      .then(attemptRefusedAttachUsing(ValidName, Fixed))
      .expect(invariant and phase == Detached and not(obs.returned) and not(lastAttempt.accepted)
        and lastAttempt.rejection == SystemShuttingDown)
      .then(completeShutdown).expect(invariant and systemState == SystemTerminated and obs.systemDown)
      .then(attemptRefusedAttachUsing(ValidName, Fixed))
      .expect(invariant and phase == Detached and not(obs.returned) and not(lastAttempt.accepted)
        and lastAttempt.rejection == SystemShuttingDown)

  run completeShutdownDrainsPendingToDeadLettersTest =
    init.then(attachWith(false)).expect(invariant and phase == Waiting)
      .then(tell).expect(invariant and pending == [1])
      .then(drive).expect(invariant and phase == Running and obs.delivered == [1])
      .then(tell).expect(invariant and pending == [2])
      .then(beginShutdown).expect(invariant and systemState == SystemTerminating)
      .then(completeShutdown)
      .expect(invariant and phase == Down and pending == [] and obs.delivered == [1] and obs.deadLetters == [2])

  run shutdownLeavesARefusedPoolItsMessagesTest =
    init.then(attachPoolWith(true))
      .then(tell).expect(invariant and pending == [1])
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(invariant and phase == Down and pending == [1] and obs.deadLetters == [])

  // Negative controls for synchronous actorOf refusal leaks (#1853).
  run acceptInvalidNameViolatesInvariantTest =
    init.then(attemptRefusedAttachUsing(InvalidName, AcceptInvalidName))
      .expect(lastAttempt.accepted and not(invalidActorNameIsRefused) and not(invariant))

  run acceptDuplicateNameViolatesInvariantTest =
    init.then(attachWith(false))
      .then(attemptRefusedAttachUsing(ValidName, AcceptDuplicateName))
      .expect(lastAttempt.accepted and not(duplicateActorNameIsRefused) and not(invariant))

  run acceptWhileTerminatingViolatesInvariantTest =
    init.then(beginShutdown)
      .then(attemptRefusedAttachUsing(ValidName, AcceptWhileTerminating))
      .expect(lastAttempt.accepted and not(shuttingDownRefusesActorOf) and not(invariant))

  run acceptAfterTerminatedViolatesInvariantTest =
    init.then(beginShutdown)
      .then(completeShutdown)
      .then(attemptRefusedAttachUsing(ValidName, AcceptWhileTerminating))
      .expect(lastAttempt.accepted and not(shuttingDownRefusesActorOf) and not(invariant))

  // Negative controls for the 5 broken modes (#1852, #3039).
  run refuseQueueViolatesInvariantTest =
    init.then(attachUsing(true, RefuseQueue))
      .expect(phase == Refused and not(obs.returned) and not(queueFailureFailsInitialization) and not(invariant))

  run skipInitFailureViolatesInvariantTest =
    init.then(attachWith(true))
      .then(tell)
      .then(driveUsing(SkipInitFailure))
      .expect(phase == Running and obs.started == 1 and obs.initFailures == 0
        and not(queueFailureFailsInitialization) and not(invariant))

  run refusePoolViolatesInvariantTest =
    init.then(attachPoolUsing(true, RefusePool))
      .expect(phase == Refused and not(obs.returned) and not(routeeRefusalFailsTheGuardian) and not(invariant))

  run buildAtAttachViolatesInvariantTest =
    init.then(attachUsing(false, BuildAtAttach))
      .expect(phase == Waiting and obs.queueBuilt == 1 and not(queueBuiltInTheGuardianTurn) and not(invariant))

  run releaseHeldViolatesInvariantTest =
    init.then(attachPoolWith(true))
      .then(tell)
      .then(driveUsing(ReleaseHeld))
      .expect(phase == Down and obs.deadLetters == [1] and not(routeeRefusalFailsTheGuardian) and not(invariant))
}
