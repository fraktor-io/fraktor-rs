// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Lifetime boundary between an actor system owner and an attached weak-reference
// `SystemDriver` (`EmbassyPump` or `WasmPump`) on a single-threaded non-blocking host.
//
// Pekko's `ActorSystem` runs on JVM threads and ends through `terminate` / `close`.
// On cooperative single-threaded hosts (Embassy and Wasm), a driver advances turns
// without owning the system. When the owner drops while a driver is attached, the
// owner transfers its self-keep-alive reference under `Executor::inner`, starts
// termination without blocking, and wakes the driver. If the driver detaches first,
// it settles any stored reference outside the lock. If `/` failed, `when_terminated`
// stays open and forced release wakes any attached driver.
//
// A turn of the system belongs to one party. A caller that waits, such as
// `AskFuture::await_result`, takes turns only while no driver is attached, and no
// driver can attach during such a turn (`Executor::enter_caller_turn`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093-1141, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:455-491
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:339-351
// Differences: cooperative hosts never wait in `Drop` (docs/pekko-differences/2778-drop-of-a-system.yaml).
module system_driver_lifetime_rules {
  // fraktor-added: which cooperative pump host is driving the system.
  type PumpKind = Embassy | Wasm

  // fraktor-added: terminal outcome observed by an attached pump.
  type DriverEnd = DrivePending | DriveTerminated | DriveReleased

  // fraktor-added: observable contract of a cooperatively driven actor system.
  type Contract = {
    ownerGone: bool,
    ownerMayWait: bool,
    ownerReturned: bool,
    hasPool: bool,
    driverAttached: bool,
    hasHostJob: bool,
    terminating: bool,
    kept: bool,
    rootFailed: bool,
    completed: bool,
    released: bool,
    driverWoken: bool,
    driverEnd: DriverEnd,
    waiterInTurn: bool,
    waiterStepped: bool,
  }

  // fraktor-added: a retained system without an owner has a pool, an attached driver, or an accepted host job to finish termination.
  pure def noStrandedSystem(c: Contract): bool =
    (c.ownerGone and c.kept) implies (c.hasPool or c.driverAttached or c.hasHostJob)

  // fraktor-added: a drop inside a single-threaded cooperative host never waits.
  pure def ownerNeverWaitsOnSelf(c: Contract): bool =
    (c.ownerGone and not(c.ownerMayWait)) implies c.ownerReturned

  // fraktor-added: a driver alone does not keep a system alive once termination is over or released.
  pure def driverHoldsNoSystem(c: Contract): bool =
    (c.ownerGone and not(c.terminating)) implies not(c.kept)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  pure def rootFailureStaysOpen(c: Contract): bool =
    c.rootFailed implies not(c.completed)

  // fraktor-added: a forced release wakes an attached driver so it can observe `DriveEnd::Released`.
  pure def releaseWakesDriver(c: Contract): bool =
    (c.released and c.driverAttached and c.driverEnd != DriveReleased) implies c.driverWoken

  // fraktor-added: a waiting caller and an attached driver never run the system at the same time.
  pure def turnsHaveOneOwner(c: Contract): bool =
    not(c.driverAttached and c.waiterInTurn) and not(c.waiterStepped)

  // fraktor-added: all six lifetime invariants combined.
  pure def contractHolds(c: Contract): bool = and {
    noStrandedSystem(c),
    ownerNeverWaitsOnSelf(c),
    driverHoldsNoSystem(c),
    rootFailureStaysOpen(c),
    releaseWakesDriver(c),
    turnsHaveOneOwner(c),
  }
}

module system_driver_lifetime_boundary {
  import system_driver_lifetime_rules.*

  // fraktor-added: default host before a system is started.
  pure val DEFAULT_PUMP: PumpKind = Embassy

  // fraktor-added: whether the application still holds the `ActorSystem`.
  type OwnerState = NoOwner | OwnerPresent | OwnerGone

  // fraktor-added: whether a `SystemDriver` pump is currently attached.
  type DriverState = DriverDetached | DriverAttached

  // fraktor-added: lifecycle stage of the driven actor system.
  type SystemLifecycle = Idle | Active | Terminating | Completed | RootFailed | RootReleased

  // fraktor-added: whether a waiting caller is in the middle of a turn that it takes itself.
  type TurnState = NoTurn | WaitTurn

  // fraktor-added: single state record of the owner, driver, waiting caller, and system.
  type State = {
    pump: PumpKind,
    owner: OwnerState,
    driver: DriverState,
    lifecycle: SystemLifecycle,
    returned: bool,
    kept: bool,
    completed: bool,
    released: bool,
    driverWoken: bool,
    driverEnd: DriverEnd,
    turn: TurnState,
    attachRefused: bool,
    waiterStepped: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: initial state before a system is created.
  pure val initial: State = {
    pump: DEFAULT_PUMP,
    owner: NoOwner,
    driver: DriverDetached,
    lifecycle: Idle,
    returned: false,
    kept: false,
    completed: false,
    released: false,
    driverWoken: false,
    driverEnd: DrivePending,
    turn: NoTurn,
    attachRefused: false,
    waiterStepped: false,
  }

  // fraktor-added: project the model state into the boundary contract.
  pure def view(s: State): Contract = {
    ownerGone: s.owner == OwnerGone,
    ownerMayWait: false,
    ownerReturned: s.returned,
    hasPool: false,
    driverAttached: s.driver == DriverAttached,
    hasHostJob: false,
    terminating: s.lifecycle == Terminating,
    kept: s.kept,
    rootFailed: s.lifecycle == RootFailed or s.lifecycle == RootReleased,
    completed: s.completed,
    released: s.released,
    driverWoken: s.driverWoken,
    driverEnd: s.driverEnd,
    waiterInTurn: s.turn == WaitTurn,
    waiterStepped: s.waiterStepped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1137-1141
  pure def ownerDropped(s: State): State = match s.lifecycle {
    | Completed => { ...s, owner: OwnerGone, returned: true, kept: false }
    | RootFailed => {
        ...s,
        owner: OwnerGone,
        lifecycle: RootReleased,
        returned: true,
        kept: false,
        completed: false,
        released: true,
        driverWoken: s.driver == DriverAttached,
      }
    | _ =>
      if (s.driver == DriverAttached) {
        ...s,
        owner: OwnerGone,
        lifecycle: Terminating,
        returned: true,
        kept: true,
        driverWoken: true,
      } else {
        ...s,
        owner: OwnerGone,
        lifecycle: Completed,
        returned: true,
        kept: false,
        completed: true,
        released: false,
        driverWoken: false,
      }
  }

  // fraktor-added: state transition when the attached driver pumps until idle or finished.
  pure def pumped(s: State): State = match s.lifecycle {
    | Active => { ...s, driverWoken: false, driverEnd: DrivePending }
    | RootFailed => { ...s, driverWoken: false, driverEnd: DrivePending }
    | Terminating => {
        ...s,
        lifecycle: Completed,
        kept: false,
        completed: true,
        driverWoken: false,
        driverEnd: DriveTerminated,
      }
    | Completed => { ...s, driverWoken: false, driverEnd: DriveTerminated }
    | RootReleased => { ...s, driverWoken: false, driverEnd: DriveReleased }
    | Idle => s
  }

  // fraktor-added: state transition when the attached driver is dropped and settles any handed-over reference.
  pure def driverDropped(s: State): State =
    if (s.owner == OwnerGone and s.lifecycle == Terminating) {
      ...s,
      driver: DriverDetached,
      lifecycle: Completed,
      kept: false,
      completed: true,
      released: false,
      driverWoken: false,
      driverEnd: DrivePending,
    } else {
      ...s,
      driver: DriverDetached,
      driverWoken: false,
      driverEnd: DrivePending,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  action init: bool = state' = initial

  // fraktor-added: create a system configured with the given cooperative host pump.
  action startWith(pump: PumpKind): bool = all {
    state.lifecycle == Idle,
    state' = { ...initial, pump: pump, owner: OwnerPresent, lifecycle: Active },
  }

  // fraktor-added: start a system on either Embassy or Wasm.
  action start: bool = {
    nondet pump = Set(Embassy, Wasm).oneOf()
    startWith(pump)
  }

  // fraktor-added: attach an `EmbassyPump` or `WasmPump` without taking ownership.
  action attachDriver: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverDetached,
    state.lifecycle != Idle,
    state.turn == NoTurn,
    state' = { ...state, driver: DriverAttached, driverWoken: true, driverEnd: DrivePending },
  }

  // fraktor-added: a blocking wait takes a turn, which stands still inside an actor's `receive`.
  action beginWaitTurn: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverDetached,
    state.lifecycle == Active,
    state.turn == NoTurn,
    state' = { ...state, turn: WaitTurn },
  }

  // fraktor-added: attaching during the turn is refused with `DriverAttachError::ManualDriveInProgress`.
  action attachInWaitTurn: bool = all {
    state.turn == WaitTurn,
    state' = { ...state, attachRefused: true },
  }

  // fraktor-added: the turn ends, and a driver can attach again.
  action endWaitTurn: bool = all {
    state.turn == WaitTurn,
    state' = { ...state, turn: NoTurn, attachRefused: false },
  }

  // fraktor-added: a blocking wait beside an attached driver leaves its message to the driver.
  action waitBesideDriver: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverAttached,
    state.lifecycle == Active,
    state' = { ...state, driverWoken: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1126
  action requestTerminate: bool = all {
    state.owner == OwnerPresent,
    state.lifecycle == Active,
    state.turn == NoTurn,
    state' = {
      ...state,
      lifecycle: Terminating,
      driverWoken: if (state.driver == DriverAttached) true else state.driverWoken,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  action failRoot: bool = all {
    state.owner == OwnerPresent,
    state.lifecycle == Active,
    state.turn == NoTurn,
    state' = { ...state, lifecycle: RootFailed, driverWoken: false },
  }

  // fraktor-added: drive the attached pump until idle or finished.
  action pumpToIdle: bool = all {
    state.driver == DriverAttached,
    state.driverEnd == DrivePending,
    state' = pumped(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:345-351
  action dropOwner: bool = all {
    state.owner == OwnerPresent,
    state.turn == NoTurn,
    state' = ownerDropped(state),
  }

  // fraktor-added: drop the attached driver, detaching and settling any stored reference outside `Executor::inner`.
  action dropDriver: bool = all {
    state.driver == DriverAttached,
    state' = driverDropped(state),
  }

  // fraktor-added: stutter once both owner and driver have left.
  action rest: bool = all {
    state.owner == OwnerGone,
    state.driver == DriverDetached,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start,
    attachDriver,
    beginWaitTurn,
    attachInWaitTurn,
    endWaitTurn,
    waitBesideDriver,
    requestTerminate,
    failRoot,
    pumpToIdle,
    dropOwner,
    dropDriver,
    rest,
  }

  // fraktor-added: negative control, a leaving driver discards the handed-over reference without settling the system.
  action mutantLeavingDriverDiscardsRef: bool = all {
    state.owner == OwnerGone,
    state.driver == DriverAttached,
    state.lifecycle == Terminating,
    state.kept,
    state' = {
      ...state,
      driver: DriverDetached,
      kept: true,
      completed: false,
      driverWoken: false,
      driverEnd: DrivePending,
    },
  }

  // fraktor-added: negative control, forced release after root failure does not wake the idle attached driver.
  action mutantReleaseDoesNotWakeDriver: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverAttached,
    state.lifecycle == RootFailed,
    not(state.driverWoken),
    state' = { ...ownerDropped(state), driverWoken: false },
  }

  // fraktor-added: negative control, the driver keeps the system alive after pumping termination to completion.
  action mutantDriverKeepsSystemAlive: bool = all {
    state.owner == OwnerGone,
    state.driver == DriverAttached,
    state.lifecycle == Terminating,
    state' = { ...pumped(state), kept: true },
  }

  // fraktor-added: negative control, dropping the owner after root failure erroneously completes `when_terminated`.
  action mutantRootFailureCompletes: bool = all {
    state.owner == OwnerPresent,
    state.lifecycle == RootFailed,
    state' = { ...ownerDropped(state), completed: true },
  }

  // fraktor-added: negative control, dropping the owner on a cooperative host waits on itself instead of returning.
  action mutantOwnerWaitsOnSelf: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverAttached,
    Set(Active, Terminating).contains(state.lifecycle),
    state' = { ...ownerDropped(state), returned: false },
  }

  // fraktor-added: negative control, a driver attaches while a blocking wait is in a turn.
  action mutantAttachInWaitTurn: bool = all {
    state.turn == WaitTurn,
    not(state.attachRefused),
    state' = { ...state, driver: DriverAttached, driverWoken: true, driverEnd: DrivePending },
  }

  // fraktor-added: negative control, a blocking wait runs work beside an attached driver.
  action mutantWaitStepsBesideDriver: bool = all {
    state.owner == OwnerPresent,
    state.driver == DriverAttached,
    state.lifecycle == Active,
    state' = { ...state, driverWoken: true, waiterStepped: true },
  }

  // fraktor-added: walks that may take `mutantLeavingDriverDiscardsRef`.
  action mutantStepLeavingDriverDiscardsRef: bool = any { step, mutantLeavingDriverDiscardsRef }

  // fraktor-added: walks that may take `mutantReleaseDoesNotWakeDriver`.
  action mutantStepReleaseDoesNotWakeDriver: bool = any { step, mutantReleaseDoesNotWakeDriver }

  // fraktor-added: walks that may take `mutantDriverKeepsSystemAlive`.
  action mutantStepDriverKeepsSystemAlive: bool = any { step, mutantDriverKeepsSystemAlive }

  // fraktor-added: walks that may take `mutantRootFailureCompletes`.
  action mutantStepRootFailureCompletes: bool = any { step, mutantRootFailureCompletes }

  // fraktor-added: walks that may take `mutantOwnerWaitsOnSelf`.
  action mutantStepOwnerWaitsOnSelf: bool = any { step, mutantOwnerWaitsOnSelf }

  // fraktor-added: walks that may take `mutantAttachInWaitTurn`.
  action mutantStepAttachInWaitTurn: bool = any { step, mutantAttachInWaitTurn }

  // fraktor-added: walks that may take `mutantWaitStepsBesideDriver`.
  action mutantStepWaitStepsBesideDriver: bool = any { step, mutantWaitStepsBesideDriver }

  // fraktor-added: all six contract invariants hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    (state.driver == DriverAttached and state.driverEnd == DriveTerminated) implies state.completed,
    (state.driver == DriverAttached and state.driverEnd == DriveReleased) implies (state.released and not(state.completed)),
  }

  // fraktor-added: owner drops while driver is attached; driver finishes termination and releases the system.
  run ownerDropsThenDriverPumpsTest = init
    .then(startWith(Embassy))
    .then(attachDriver)
    .then(pumpToIdle)
    .then(dropOwner)
    .expect(state.returned and state.kept and state.driverWoken and invariant)
    .then(pumpToIdle)
    .expect(state.completed and not(state.kept) and state.driverEnd == DriveTerminated and invariant)

  // fraktor-added: owner drops while driver is attached; leaving driver settles the handed-over reference.
  run ownerDropsThenDriverLeavesTest = init
    .then(startWith(Wasm))
    .then(attachDriver)
    .then(dropOwner)
    .expect(state.returned and state.kept and invariant)
    .then(dropDriver)
    .expect(state.completed and not(state.kept) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  run rootFailureWakesDriverTest = init
    .then(startWith(Embassy))
    .then(attachDriver)
    .then(failRoot)
    .expect(not(state.driverWoken) and not(state.completed) and invariant)
    .then(dropOwner)
    .expect(state.released and not(state.completed) and not(state.kept) and state.driverWoken and invariant)
    .then(pumpToIdle)
    .expect(state.driverEnd == DriveReleased and not(state.completed) and invariant)

  // fraktor-added: driver detaches before owner drops; owner drop settles immediately with no stranded system.
  run driverDetachesBeforeOwnerDropsTest = init
    .then(startWith(Wasm))
    .then(attachDriver)
    .then(dropDriver)
    .then(dropOwner)
    .expect(state.returned and state.completed and not(state.kept) and invariant)

  // fraktor-added: a driver attaches after the turn of a blocking wait, not during it.
  run driverAttachesAfterWaitTurnTest = init
    .then(startWith(Embassy))
    .then(beginWaitTurn)
    .then(attachInWaitTurn)
    .expect(state.attachRefused and state.driver == DriverDetached and invariant)
    .then(endWaitTurn)
    .then(attachDriver)
    .expect(state.driver == DriverAttached and invariant)

  // fraktor-added: a blocking wait beside a driver wakes the driver and runs nothing itself.
  run waitLeavesWorkToDriverTest = init
    .then(startWith(Wasm))
    .then(attachDriver)
    .then(pumpToIdle)
    .then(waitBesideDriver)
    .expect(state.driverWoken and not(state.waiterStepped) and invariant)

  // fraktor-added: negative control breaks `turnsHaveOneOwner` by attaching during a turn.
  run mutantAttachInWaitTurnTest = init
    .then(startWith(Embassy))
    .then(beginWaitTurn)
    .then(mutantAttachInWaitTurn)
    .expect(not(turnsHaveOneOwner(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `turnsHaveOneOwner` by a wait that steps beside a driver.
  run mutantWaitStepsBesideDriverTest = init
    .then(startWith(Wasm))
    .then(attachDriver)
    .then(mutantWaitStepsBesideDriver)
    .expect(not(turnsHaveOneOwner(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noStrandedSystem`.
  run mutantLeavingDriverDiscardsRefTest = init
    .then(startWith(Embassy))
    .then(attachDriver)
    .then(dropOwner)
    .then(mutantLeavingDriverDiscardsRef)
    .expect(not(noStrandedSystem(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `releaseWakesDriver`.
  run mutantReleaseDoesNotWakeDriverTest = init
    .then(startWith(Wasm))
    .then(attachDriver)
    .then(failRoot)
    .then(mutantReleaseDoesNotWakeDriver)
    .expect(not(releaseWakesDriver(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `driverHoldsNoSystem`.
  run mutantDriverKeepsSystemAliveTest = init
    .then(startWith(Embassy))
    .then(attachDriver)
    .then(dropOwner)
    .then(mutantDriverKeepsSystemAlive)
    .expect(not(driverHoldsNoSystem(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `rootFailureStaysOpen`.
  run mutantRootFailureCompletesTest = init
    .then(startWith(Wasm))
    .then(failRoot)
    .then(mutantRootFailureCompletes)
    .expect(not(rootFailureStaysOpen(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownerNeverWaitsOnSelf`.
  run mutantOwnerWaitsOnSelfTest = init
    .then(startWith(Embassy))
    .then(attachDriver)
    .then(mutantOwnerWaitsOnSelf)
    .expect(not(ownerNeverWaitsOnSelf(view(state))) and not(invariant))
}
