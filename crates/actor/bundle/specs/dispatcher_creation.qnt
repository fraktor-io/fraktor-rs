// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// Making a thread pool dispatcher's executor while other callers ask for it
// (#1513): the creation that `dispatcher_lifecycle.qnt` takes as one step,
// opened into the steps of two callers.
//
// Written from Pekko v2.0.0 alone (clean room):
// - `dispatch/Dispatcher.scala:52-53`: `LazyExecutorServiceDelegate` makes
//   the executor in a `lazy val`, whose monitor blocks every other caller
//   until it is made; a `lazy val` whose initializer throws is made again by
//   the next caller.
// - `dispatch/Dispatcher.scala:146-150`: `shutdown` swaps in a fresh lazy
//   delegate, so a creation of the old one is not used afterwards.
//
// The factory runs outside the dispatcher's lock. One caller reserves the
// creation and runs the factory (`creating`). On a host that can block a
// caller (`hostWaits`), another caller registers as its waiter (`waiting`),
// as the `lazy val`'s monitor makes it. A host with no wait signal or no
// execution context cannot block it, so it runs the factory too without the
// reservation (`racing`), and the executor installed second is shut down
// unused (docs/pekko-differences/1513-no-wait-signal-creation.yaml).
// The last inhabitant leaving, or termination, ends the creation's
// generation (`dispatcher_lifecycle.qnt` keeps the shutdown that follows):
// the factory calls go on (`stale`) and their executors are shut down
// unused, the waiter is refused, and a new creation may start at once.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: a caller is in the factory or waiting between any two other
//   steps, including the end of its generation.
// - unrun Drop: a factory that panics drops its reservation, which wakes the
//   waiter; the waiter then makes the executor itself.
// - re-entry: the factory of `first` calls back into the dispatcher
//   (`firstReenters`). A host that names the caller's execution context
//   refuses the call back, which would otherwise wait for itself; the call
//   gets no executor and the factory goes on (`CreationJoin::of`, proved in
//   tools/lean/product/DispatcherLifecycle). The racing host of this spec names no
//   context either, so the call back cannot be told from another caller: it
//   makes and installs an executor of its own, and `first`'s is shut down
//   unused when its factory returns.
//
// The callers are alike, so `second` asks only after `first`.
//
// Broken modes, each the negative control of one invariant:
// - `forgetWaiters`: a factory that panics leaves its waiter asleep with no
//   creation to wake it (`waitersFollowCreation`).
// - `racingCreate`: on a host that can wait, a caller that finds a creation in
//   flight reserves and runs the factory too (`oneCreationAtATime`).
// - `refuseWithoutWaiting`: on a host that cannot wait, a caller that finds a
//   creation in flight is refused, and its task rejected (`noStranded`).
// - `reentryWaits`: the factory's call back waits for the creation it is part
//   of (`reentryNeverWaits`).
// - `retainOldGeneration`: a task submission retrying after `terminate` retains
//   the retired generation instead of sampling the new one, stranding the
//   attached task (`noStranded`).
// - `leaveDropsTask`: `leave` detaches without requiring an actor attachment,
//   removing a task submission's own inhabitant (`taskKeepsInhabitant`).
module dispatcher_creation {
  pure val MAX_INHABITANTS = 2

  // Where a caller that asked for the executor is (`executor_for`).
  pure val IDLE = "idle"
  pure val CREATING = "creating"
  pure val RACING = "racing"
  pure val STALE = "stale"
  pure val WAITING = "waiting"
  pure val GOT = "got"
  pure val REFUSED = "refused"
  pure val PANICKED = "panicked"

  var mode: str
  var hostWaits: bool
  var inhabitants: int
  var live: bool
  var terminated: bool
  var shutdowns: int
  var stranded: bool
  var first: str
  var second: str
  // Whether `first` is a task submission still holding its own inhabitant.
  var taskHeld: bool
  // The factory's call back into the dispatcher.
  var reentry: str

  // A caller that finds a creation in flight waits for it on a host that can
  // block it, and races it on one that cannot.
  pure def joinCreation(m: str, waits: bool): str =
    if (m == "racingCreate") CREATING
    else if (waits) WAITING
    else if (m == "refuseWithoutWaiting") REFUSED
    else RACING

  // The end of a creation's generation: its factory calls go on unheeded,
  // and its waiter is refused.
  pure def retire(caller: str): str =
    if (caller == CREATING or caller == RACING) STALE else if (caller == WAITING) REFUSED else caller

  pure def inFactory(caller: str): bool = caller == CREATING or caller == RACING or caller == STALE

  val creationInFlight: bool = first == CREATING or second == CREATING

  action initWith(m: str, waits: bool): bool = all {
    mode' = m,
    hostWaits' = waits,
    inhabitants' = 0,
    live' = false,
    terminated' = false,
    shutdowns' = 0,
    stranded' = false,
    first' = IDLE,
    second' = IDLE,
    taskHeld' = false,
    reentry' = IDLE,
  }

  // Either kind of host.
  action init = { nondet waits = Set(true, false).oneOf() initWith("fixed", waits) }
  action initWaitingHost = initWith("fixed", true)
  action initRacingHost = initWith("fixed", false)
  action initForgetWaiters = initWith("forgetWaiters", true)
  action initRacingCreate = initWith("racingCreate", true)
  action initRefuseWithoutWaiting = initWith("refuseWithoutWaiting", false)
  action initReentryWaits = initWith("reentryWaits", true)
  action initRetainOldGeneration = initWith("retainOldGeneration", true)
  action initLeaveDropsTask = initWith("leaveDropsTask", true)

  // The callers' steps change only the callers, the executor and its count.
  action move(f: str, s: str, nowLive: bool, extraShutdowns: int, strand: bool): bool = all {
    first' = f,
    second' = s,
    taskHeld' = taskHeld,
    reentry' = reentry,
    live' = nowLive,
    shutdowns' = shutdowns + extraShutdowns,
    stranded' = (stranded or strand),
    inhabitants' = inhabitants,
    terminated' = terminated,
    hostWaits' = hostWaits,
    mode' = mode,
  }

  // An actor attaches.
  action arrive = all {
    inhabitants < MAX_INHABITANTS,
    not(terminated),
    inhabitants' = inhabitants + 1,
    first' = first,
    second' = second,
    taskHeld' = taskHeld,
    reentry' = reentry,
    live' = live,
    shutdowns' = shutdowns,
    stranded' = stranded,
    terminated' = terminated,
    hostWaits' = hostWaits,
    mode' = mode,
  }

  // An actor detaches. Requires an actor attachment (not a task's own
  // inhabitant). The last inhabitant leaving ends the generation.
  action leave = all {
    inhabitants > (if (taskHeld and mode != "leaveDropsTask") 1 else 0),
    inhabitants' = inhabitants - 1,
    val ends = inhabitants == 1
    all {
      first' = if (ends) retire(first) else first,
      second' = if (ends) retire(second) else second,
      taskHeld' = taskHeld,
      reentry' = reentry,
      live' = live,
      shutdowns' = shutdowns,
      stranded' = stranded,
      terminated' = terminated,
      hostWaits' = hostWaits,
      mode' = mode,
    },
  }

  // The system terminates: the executor is shut down, the generation ends,
  // and no new caller asks.
  action terminate = all {
    not(terminated),
    terminated' = true,
    first' = retire(first),
    second' = retire(second),
    taskHeld' = taskHeld,
    reentry' = reentry,
    live' = false,
    shutdowns' = if (live) shutdowns + 1 else shutdowns,
    inhabitants' = inhabitants,
    stranded' = stranded,
    hostWaits' = hostWaits,
    mode' = mode,
  }

  // A caller holding an inhabitant finds no executor and no creation, and
  // reserves the creation: it runs the factory outside the lock.
  action beginCreate(caller: str, other: str, isFirst: bool): bool = all {
    caller == IDLE,
    not(terminated),
    inhabitants > 0,
    not(live),
    other != CREATING,
    other != RACING,
    if (isFirst) move(CREATING, second, live, 0, false) else move(first, CREATING, live, 0, false),
  }

  // A caller holding an inhabitant finds the creation in flight, and waits
  // for it or races it. An executor already installed, as the factory's call
  // back installs one on a host that names no context, is taken first.
  action awaitCreation(caller: str, other: str, isFirst: bool): bool = all {
    caller == IDLE,
    not(terminated),
    inhabitants > 0,
    other == CREATING,
    val joined = if (live) GOT else joinCreation(mode, hostWaits)
    val refused = joined == REFUSED
    if (isFirst) move(joined, second, live, 0, refused) else move(first, joined, live, 0, refused),
  }

  // The factory returns. A current call installs the executor and wakes the
  // waiter, which takes it, or takes the executor a racer installed first and
  // shuts its own down unused; a stale mailbox lookup shuts its executor down
  // unused (a stale task submission retries via `firstRetriesAfterTerminate`).
  action factoryReturns(caller: str, other: str, isFirst: bool): bool = all {
    inFactory(caller),
    not(isFirst and taskHeld and caller == STALE),
    if (caller == STALE) {
      if (isFirst) move(REFUSED, second, live, 1, false) else move(first, REFUSED, live, 1, false)
    } else if (live) {
      if (isFirst) move(GOT, second, live, 1, false) else move(first, GOT, live, 1, false)
    } else {
      val theirs = if (other == WAITING) GOT else other
      if (isFirst) move(GOT, theirs, true, 0, false) else move(theirs, GOT, true, 0, false)
    },
  }

  // The factory panics. A current creation's reservation is released and its
  // waiter woken; finding no executor and no creation, the waiter makes it.
  // When a task submission's factory panics, `CreationReservation::drop` wakes
  // waiters before `TaskCleanup::drop` detaches the task's inhabitant; if it
  // was the last inhabitant, the generation ends and a woken waiter either
  // enters the factory as `STALE` or is `REFUSED` before re-entering.
  action factoryPanics(caller: str, other: str, isFirst: bool): bool = {
    val releasesTask = isFirst and taskHeld
    val ends = releasesTask and inhabitants == 1
    val woken = if (caller == CREATING and other == WAITING and mode != "forgetWaiters") CREATING else other
    val outcomes =
      if (ends and caller == CREATING and other == WAITING and mode != "forgetWaiters") Set(STALE, REFUSED)
      else Set(if (ends) retire(woken) else woken)
    nondet nextOther = outcomes.oneOf()
    all {
      inFactory(caller),
      first' = if (isFirst) PANICKED else nextOther,
      second' = if (isFirst) nextOther else PANICKED,
      taskHeld' = if (releasesTask) false else taskHeld,
      reentry' = reentry,
      live' = live,
      shutdowns' = shutdowns,
      stranded' = stranded,
      inhabitants' = if (releasesTask) inhabitants - 1 else inhabitants,
      terminated' = terminated,
      hostWaits' = hostWaits,
      mode' = mode,
    }
  }

  // The factory of `first` calls back into the dispatcher while it makes the
  // executor.
  action firstReenters = all {
    first == CREATING,
    reentry == IDLE,
    inhabitants > 0,
    reentry' = if (mode == "reentryWaits") WAITING else if (hostWaits) REFUSED else GOT,
    live' = if (mode != "reentryWaits" and not(hostWaits)) true else live,
    first' = first,
    second' = second,
    taskHeld' = taskHeld,
    inhabitants' = inhabitants,
    terminated' = terminated,
    shutdowns' = shutdowns,
    stranded' = stranded,
    hostWaits' = hostWaits,
    mode' = mode,
  }

  // A task-submission caller (`execute`) attaches its inhabitant and reserves
  // executor creation when no executor or creation is in flight.
  action firstSubmits = all {
    first == IDLE,
    not(terminated),
    inhabitants < MAX_INHABITANTS,
    not(live),
    second != CREATING,
    second != RACING,
    inhabitants' = inhabitants + 1,
    first' = CREATING,
    second' = second,
    taskHeld' = true,
    reentry' = reentry,
    live' = live,
    shutdowns' = shutdowns,
    stranded' = stranded,
    terminated' = terminated,
    hostWaits' = hostWaits,
    mode' = mode,
  }

  // A task-submission caller (`execute`) whose stale creation was retired by
  // `terminate` shuts down its unused executor and retries once in the new
  // generation while still holding its inhabitant (`lazy_dispatcher_executor.rs:329-332`).
  action firstRetriesAfterTerminate = all {
    terminated,
    taskHeld,
    inhabitants > 0,
    first == STALE,
    second != RACING,
    if (mode == "retainOldGeneration") {
      move(REFUSED, second, live, 1, true)
    } else if (live) {
      move(GOT, second, live, 1, false)
    } else if (second == CREATING) {
      val joined = joinCreation(mode, hostWaits)
      val refused = joined == REFUSED
      move(joined, second, live, 1, refused)
    } else {
      move(CREATING, second, live, 1, false)
    },
  }

  action firstCreates = beginCreate(first, second, true)
  action secondCreates = all { first != IDLE, beginCreate(second, first, false) }
  action secondJoins = all { first != IDLE, awaitCreation(second, first, false) }
  action firstMakes = factoryReturns(first, second, true)
  action secondMakes = factoryReturns(second, first, false)
  action firstPanics = factoryPanics(first, second, true)
  action secondPanics = factoryPanics(second, first, false)

  action step = any {
    arrive, leave, terminate,
    firstSubmits, firstRetriesAfterTerminate,
    firstCreates, secondCreates, secondJoins, firstMakes, secondMakes, firstPanics, secondPanics, firstReenters,
  }

  // A waiter sleeps only while a creation is in flight to wake it.
  val waitersFollowCreation: bool = (first == WAITING or second == WAITING) implies creationInFlight

  // One reservation per generation.
  val oneCreationAtATime: bool = not(first == CREATING and second == CREATING)

  // Only a host that cannot block a caller races a creation.
  val racingOnlyWithoutWaiting: bool = hostWaits implies (first != RACING and second != RACING)

  // A caller that holds an inhabitant is never refused in its generation.
  val noStranded: bool = not(stranded)

  // A caller gets the executor only once one is installed, and it stays
  // until termination.
  val gotMeansLive: bool = (first == GOT or second == GOT) implies (live or terminated)

  // The factory's call back never waits for the creation it is part of.
  val reentryNeverWaits: bool = reentry != WAITING

  // A task submission that holds its task keeps an inhabitant.
  val taskKeepsInhabitant: bool = taskHeld implies inhabitants > 0

  val invariant: bool = all {
    reentryNeverWaits,
    waitersFollowCreation,
    oneCreationAtATime,
    racingOnlyWithoutWaiting,
    noStranded,
    gotMeansLive,
    taskKeepsInhabitant,
    inhabitants >= 0,
    inhabitants <= MAX_INHABITANTS,
  }

  // A caller that asks while the executor is made waits for it and gets the
  // same executor.
  run concurrentCallerWaitsForCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 0 and invariant)

  // A factory that panics wakes its waiter, which makes the executor.
  run waiterCreatesAfterFactoryPanicTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics)
      .expect(not(live) and first == PANICKED and second == CREATING and invariant)
      .then(secondMakes)
      .expect(live and second == GOT and shutdowns == 0 and invariant)

  // The last inhabitant leaves while the executor is made: the waiter is
  // refused, and the executor the factory returns is shut down unused.
  run lastLeaveRetiresCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(leave)
      .expect(not(live) and first == STALE and second == REFUSED and inhabitants == 0 and invariant)
      .then(firstMakes)
      .expect(not(live) and first == REFUSED and shutdowns == 1 and invariant)

  // A factory of an ended generation that panics leaves the next creation
  // free to start.
  run stalePanicLeavesCreationFreeTest =
    initWaitingHost.then(arrive).then(firstCreates).then(leave).then(firstPanics).then(arrive).then(secondCreates)
      .then(secondMakes)
      .expect(live and first == PANICKED and second == GOT and shutdowns == 0 and invariant)

  // The last inhabitant leaves while the executor is made, and a new one
  // arrives: a new creation starts while the stale factory call still runs.
  run newCreationBesideStaleCallTest =
    initWaitingHost.then(arrive).then(firstCreates).then(leave).then(arrive).then(secondCreates)
      .expect(first == STALE and second == CREATING and invariant)
      .then(firstMakes).then(secondMakes)
      .expect(live and first == REFUSED and second == GOT and shutdowns == 1 and invariant)

  // Termination ends the creation's generation too.
  run terminateRetiresCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(terminate)
      .expect(not(live) and first == STALE and inhabitants == 1 and invariant)
      .then(firstMakes)
      .expect(not(live) and first == REFUSED and shutdowns == 1 and invariant)

  // A task submission (`execute`) whose creation is retired by `terminate`
  // shuts down the stale executor, retries in the new generation, and installs
  // a fresh executor.
  run taskRetriesAfterTerminateTest =
    initWaitingHost.then(firstSubmits).then(terminate)
      .expect(not(live) and first == STALE and terminated and inhabitants == 1 and invariant)
      .then(firstRetriesAfterTerminate)
      .expect(not(live) and first == CREATING and shutdowns == 1 and invariant)
      .then(firstMakes)
      .expect(live and first == GOT and shutdowns == 1 and invariant)

  // On a host that cannot wait, both callers run the factory; the second
  // executor is shut down unused, and both callers get the first.
  run racingCallersShareOneExecutorTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstMakes).then(secondMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 1 and invariant)

  // The racer may install the executor before the reservation's holder.
  run racerInstallsFirstTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(secondMakes).then(firstMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 1 and invariant)

  // The reservation's holder panics; the racer still makes the executor.
  run racerSurvivesReserverPanicTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics).then(secondMakes)
      .expect(live and first == PANICKED and second == GOT and shutdowns == 0 and invariant)

  // The factory calls back into the dispatcher: the call is refused, and the
  // factory makes the executor.
  run reentryIsRefusedTest =
    initWaitingHost.then(arrive).then(firstCreates).then(firstReenters)
      .expect(reentry == REFUSED and first == CREATING and not(live) and invariant)
      .then(firstMakes)
      .expect(live and first == GOT and shutdowns == 0 and invariant)

  // On a host that names no context, the call back races the factory that
  // made it: it installs its executor, and the factory's is shut down unused.
  run reentryRacesWithoutContextTest =
    initRacingHost.then(arrive).then(firstCreates).then(firstReenters)
      .expect(reentry == GOT and live and invariant)
      .then(firstMakes)
      .expect(first == GOT and shutdowns == 1 and invariant)

  // The call back installed the executor before the second caller asks: the
  // second caller takes it, and the factory's executor is shut down unused.
  run reentryInstallsBeforeJoinTest =
    initRacingHost.then(arrive).then(firstCreates).then(firstReenters).then(secondJoins)
      .expect(reentry == GOT and second == GOT and first == CREATING and live and shutdowns == 0 and invariant)
      .then(firstMakes)
      .expect(first == GOT and second == GOT and shutdowns == 1 and invariant)

  run reentryWaitsTest =
    initReentryWaits.then(arrive).then(firstCreates).then(firstReenters)
      .expect(not(invariant))

  run forgetWaitersStrandsWaiterTest =
    initForgetWaiters.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics)
      .expect(not(invariant))

  run racingCreateMakesTwoTest =
    initRacingCreate.then(arrive).then(firstCreates).then(secondJoins)
      .expect(not(invariant))

  run refuseWithoutWaitingStrandsTest =
    initRefuseWithoutWaiting.then(arrive).then(firstCreates).then(secondJoins)
      .expect(not(invariant))

  run retainOldGenerationStrandsRetryTest =
    initRetainOldGeneration.then(firstSubmits).then(terminate).then(firstRetriesAfterTerminate)
      .expect(not(invariant))

  // A task submission whose factory panics releases its inhabitant during
  // unwinding.
  run taskPanicReleasesInhabitantTest =
    initWaitingHost.then(firstSubmits).then(firstPanics)
      .expect(not(live) and first == PANICKED and inhabitants == 0 and not(taskHeld) and invariant)

  // With an actor still attached, a task submission's factory panic releases
  // only the task's inhabitant and wakes the waiter to make the executor.
  run taskPanicWithActorWakesWaiterTest =
    initWaitingHost.then(arrive).then(firstSubmits).then(secondJoins).then(firstPanics)
      .expect(not(live) and first == PANICKED and second == CREATING and inhabitants == 1 and not(taskHeld) and invariant)
      .then(secondMakes)
      .expect(live and second == GOT and inhabitants == 1 and shutdowns == 0 and invariant)

  // When a task submission's factory panics and its inhabitant was the last,
  // the woken waiter either enters the factory as stale (and shuts down its
  // unused executor) or is refused directly once `TaskCleanup` detaches.
  run taskPanicRetiresWokenWaiterTest =
    initWaitingHost.then(firstSubmits).then(secondJoins).then(firstPanics)
      .expect(
        not(live) and first == PANICKED and (second == STALE or second == REFUSED) and inhabitants == 0
          and not(taskHeld) and invariant
      )
      .then(if (second == STALE) secondMakes else move(first, second, live, 0, false))
      .expect(not(live) and second == REFUSED and (shutdowns == 0 or shutdowns == 1) and invariant)

  // `leave` requires an actor attachment and cannot drop a task's inhabitant.
  run leaveRequiresActorAttachmentTest =
    initWaitingHost.then(firstSubmits).then(leave).fail()

  // A mailbox lookup does not retry after `terminate`.
  run mailboxLookupCannotRetryTest =
    initWaitingHost.then(arrive).then(firstCreates).then(terminate).then(firstRetriesAfterTerminate).fail()

  // A stale task submission retries rather than ending refused via `firstMakes`.
  run staleSubmissionMustRetryTest =
    initWaitingHost.then(firstSubmits).then(terminate).then(firstMakes).fail()

  run leaveDropsTaskInhabitantTest =
    initLeaveDropsTask.then(firstSubmits).then(leave)
      .expect(not(invariant))
}
