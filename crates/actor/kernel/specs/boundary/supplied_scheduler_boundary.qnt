// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// An actor system has one scheduler (#2724). When a `SchedulerSetup` supplies it, no
// wheel exists, so nothing asks for what only a wheel needs: the smallest tick, the
// longest delay, and somebody who steps it.
//
// | spec | Rust |
// |---|---|
// | `create` | `ActorSystem::try_with_setup`, with `SystemScheduler::new` |
// | `passTime` | the clock moves, and the driver steps the scheduler |
// | `release` | `ActorSystem::terminate` and the drop of the system |
//
// The boundary offers no threads, so the driver of the system steps the wheel by hand.
//
// The replay is crates/actor/bundle/tests/supplied_scheduler_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:62-88, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:248-253
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:480-487
// Differences: the start of a system already refuses a dispatcher whose shutdown timeout
// is too long for the wheel. In Pekko the wheel refuses it when the dispatcher schedules
// its shutdown (`dispatch/AbstractDispatcher.scala:245-262`).
module supplied_scheduler_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { tickAsked: bool, delayLimited: bool, wheelTurned: bool }

  // fraktor-added: nobody has asked for a system.
  pure val initial: Contract = { tickAsked: false, delayLimited: false, wheelTurned: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185
  pure def creationEnds(c: Contract, isSupplied: bool, refusedTick: bool, refusedDelay: bool): Contract = {
    ...c,
    tickAsked: c.tickAsked or (isSupplied and refusedTick),
    delayLimited: c.delayLimited or (isSupplied and refusedDelay),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996
  pure def timePassed(c: Contract, isSupplied: bool, turned: bool): Contract =
    { ...c, wheelTurned: c.wheelTurned or (isSupplied and turned) }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool = not(c.tickAsked or c.delayLimited or c.wheelTurned)
}

module supplied_scheduler_boundary {
  import supplied_scheduler_rules as contract
  import supplied_scheduler_rules.contractHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185
  type Scheduler = Wheel | Supplied

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:62-88
  type Tick = LongEnough | TooShort

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:248-253
  type ShutdownTimeout = InRange | TooLong

  // fraktor-added: what the caller has: nothing yet, a system, or one of the errors.
  type System = NoSystem | Running | RefusedTick | RefusedDelay

  // fraktor-added: one record. `turned` says whether the last step of the driver moved a wheel.
  type State = { scheduler: Scheduler, system: System, turned: bool, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has asked for a system.
  pure val initial: State =
    { scheduler: Wheel, system: NoSystem, turned: false, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:62-88
  pure def startOf(scheduler: Scheduler, tick: Tick, timeout: ShutdownTimeout): System =
    if (scheduler == Supplied) Running
    else if (tick == TooShort) RefusedTick
    else if (timeout == TooLong) RefusedDelay
    else Running

  // fraktor-added: the caller has the end of a creation.
  pure def created(s: State, scheduler: Scheduler, system: System): State = {
    scheduler: scheduler,
    system: system,
    turned: false,
    seen: contract::creationEnds(s.seen, scheduler == Supplied, system == RefusedTick, system == RefusedDelay),
  }

  // fraktor-added: the driver has stepped the scheduler.
  pure def stepped(s: State, turned: bool): State =
    { ...s, turned: turned, seen: contract::timePassed(s.seen, s.scheduler == Supplied, turned) }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996
  action create(scheduler: Scheduler, tick: Tick, timeout: ShutdownTimeout): bool = all {
    state.system != Running,
    state' = created(state, scheduler, startOf(scheduler, tick, timeout)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action passTime: bool = all {
    state.system == Running,
    state' = stepped(state, state.scheduler == Wheel),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1193-1196
  action release: bool = all {
    state.system == Running,
    state' = { ...state, system: NoSystem, turned: false },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet scheduler = Set(Wheel, Supplied).oneOf()
    nondet tick = Set(LongEnough, TooShort).oneOf()
    nondet timeout = Set(InRange, TooLong).oneOf()
    any { create(scheduler, tick, timeout), passTime, release }
  }

  // fraktor-added: negative control, a tick that is too short for a wheel is refused
  // although no wheel uses it.
  action mutantCreateVerifiesTheTick: bool = all {
    state.system != Running,
    state' = created(state, Supplied, RefusedTick),
  }

  // fraktor-added: negative control, a shutdown timeout that is too long for a wheel is
  // refused although the supplied scheduler would take it.
  action mutantCreateLimitsTheDelay: bool = all {
    state.system != Running,
    state' = created(state, Supplied, RefusedDelay),
  }

  // fraktor-added: negative control, an idle wheel turns beside the supplied scheduler.
  action mutantPassTimeTurnsAnIdleWheel: bool = all {
    state.system == Running,
    state.scheduler == Supplied,
    state' = stepped(state, true),
  }

  // fraktor-added: the walks of `mutantCreateVerifiesTheTick`.
  action mutantStepCreateVerifiesTheTick: bool = any { step, mutantCreateVerifiesTheTick }

  // fraktor-added: the walks of `mutantCreateLimitsTheDelay`.
  action mutantStepCreateLimitsTheDelay: bool = any { step, mutantCreateLimitsTheDelay }

  // fraktor-added: the walks of `mutantPassTimeTurnsAnIdleWheel`.
  action mutantStepPassTimeTurnsAnIdleWheel: bool = any { step, mutantPassTimeTurnsAnIdleWheel }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185
  val suppliedSchedulerStarts: bool =
    state.scheduler == Supplied implies (state.system == Running or state.system == NoSystem)

  // fraktor-added: only a wheel turns, and only in a running system.
  val onlyAWheelTurns: bool = state.turned implies (state.system == Running and state.scheduler == Wheel)

  // fraktor-added: the promises to the caller, and what they rest on.
  val invariant: bool = and {
    contractHolds(state.seen),
    suppliedSchedulerStarts,
    onlyAWheelTurns,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:62-88
  run theWheelRefusesWhatItCannotCountTest = init
    .then(create(Wheel, TooShort, TooLong)).expect(state.system == RefusedTick and invariant)
    .then(create(Wheel, LongEnough, TooLong)).expect(state.system == RefusedDelay and invariant)
    .then(create(Wheel, LongEnough, InRange)).then(passTime).expect(state.turned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185
  run aSuppliedSchedulerHasNoWheelTest = init
    .then(create(Supplied, TooShort, TooLong)).expect(state.system == Running and invariant)
    .then(passTime).expect(not(state.turned) and invariant)
    .then(release).expect(state.system == NoSystem and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantCreateVerifiesTheTickTest = init
    .then(mutantCreateVerifiesTheTick).expect(state.seen.tickAsked and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantCreateLimitsTheDelayTest = init
    .then(mutantCreateLimitsTheDelay).expect(state.seen.delayLimited and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantPassTimeTurnsAnIdleWheelTest = init
    .then(create(Supplied, LongEnough, InRange)).then(mutantPassTimeTurnsAnIdleWheel)
    .expect(state.seen.wheelTurned and not(invariant))
}
