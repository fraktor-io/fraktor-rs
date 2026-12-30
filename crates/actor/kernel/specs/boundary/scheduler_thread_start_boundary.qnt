// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// When the scheduler of a system, and the dedicated one of an extension, start a thread
// (#3601). A runtime that leaves the time to its caller outranks the signals and the
// clock that the application brings.
//
// | spec | Rust |
// |---|---|
// | `Scene` | the boundary, the runtime and the setup of a new system |
// | `start` | `ActorSystem::create_with_setup` |
// | `extend` | `WeakActorSystem::start_extension_scheduler` with a finer tick |
// | `release` | the drop of the extension's scheduler and of the system |
//
// A scene without any clock is left out, because no system starts there
// (specs/impl/system_clock_requirement_impl.qnt). The host can always make a wait
// for the clock of the platform, as the one of `std` does.
//
// The replay is crates/actor/bundle/tests/scheduler_thread_start_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267-373, cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:168-187, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:69-134
// spec: no counterpart.
// Differences: a scheduler has no thread where the platform cannot give it one, or
// nothing to sleep on (docs/pekko-differences/1513-no-wait-signal-scheduler.yaml).
module scheduler_thread_start_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { movedBehindCaller: bool, impossible: bool, left: bool }

  // fraktor-added: no scheduler has started.
  pure val initial: Contract = { movedBehindCaller: false, impossible: false, left: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:69-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267-373
  pure def startEnds(c: Contract, callerKeepsTime: bool, threadCanRun: bool, onThread: bool): Contract = {
    movedBehindCaller: c.movedBehindCaller or (callerKeepsTime and onThread),
    impossible: c.impossible or (onThread and not(threadCanRun)),
    left: c.left or (threadCanRun and not(callerKeepsTime) and not(onThread)),
  }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool = not(c.movedBehindCaller or c.impossible or c.left)
}

module scheduler_thread_start_boundary {
  import scheduler_thread_start_rules as contract
  import scheduler_thread_start_rules.contractHolds

  // fraktor-added: signals of the application on a runtime that leaves the time to its
  // caller.
  pure val SIGNALS_BESIDE_THE_CALLER: Scene = { threads: true, callerKeepsTime: true, signals: true, clock: Both }

  // fraktor-added: a clock of the application without signals.
  pure val CLOCK_WITHOUT_SIGNALS: Scene = { threads: true, callerKeepsTime: false, signals: false, clock: Both }

  // fraktor-added: signals of the application with its clock.
  pure val CLOCK_WITH_SIGNALS: Scene = { threads: true, callerKeepsTime: false, signals: true, clock: OfApplication }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:103
  // fraktor-added: `Both` is a clock of the application on a platform that has one, too.
  type Clock = OfPlatform | OfApplication | Both

  // fraktor-added: what the start of a system finds.
  type Scene = { threads: bool, callerKeepsTime: bool, signals: bool, clock: Clock }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  // fraktor-added: `ByCaller` moves only when the system is driven.
  type Scheduler = Absent | OnThread | ByCaller

  // fraktor-added: one record, with the scheduler of the system and the one of an extension.
  type State = { scene: Scene, system: Scheduler, extension: Scheduler, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system has started.
  pure val initial: State = {
    scene: { threads: false, callerKeepsTime: false, signals: false, clock: OfPlatform },
    system: Absent,
    extension: Absent,
    seen: contract::initial,
  }

  // fraktor-added: a thread sleeps on the signals of the application by any clock, and on
  // the wait of the host by the clock of the platform.
  pure def canSleep(scene: Scene): bool = scene.signals or scene.clock == OfPlatform

  // fraktor-added: the platform and the application have all that a thread needs.
  pure def threadCanRun(scene: Scene): bool = scene.threads and canSleep(scene)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:69-72
  pure def schedulerFor(scene: Scene): Scheduler =
    if (threadCanRun(scene) and not(scene.callerKeepsTime)) OnThread else ByCaller

  // fraktor-added: a new system in `scene` has the scheduler `scheduler`.
  pure def started(s: State, scene: Scene, scheduler: Scheduler): State = {
    scene: scene,
    system: scheduler,
    extension: Absent,
    seen: contract::startEnds(s.seen, scene.callerKeepsTime, threadCanRun(scene), scheduler == OnThread),
  }

  // fraktor-added: an extension has the dedicated scheduler `scheduler`.
  pure def extended(s: State, scheduler: Scheduler): State = {
    ...s,
    extension: scheduler,
    seen: contract::startEnds(s.seen, s.scene.callerKeepsTime, threadCanRun(s.scene), scheduler == OnThread),
  }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996-1017
  action start(scene: Scene): bool = all {
    state.system == Absent,
    state' = started(state, scene, schedulerFor(scene)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:168-187
  action extend: bool = all {
    state.system != Absent,
    state.extension == Absent,
    state' = extended(state, schedulerFor(state.scene)),
  }

  // fraktor-added: the owner lets both go.
  action release: bool = all {
    state.system != Absent,
    state' = { ...initial, seen: state.seen },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet threads = Set(false, true).oneOf()
    nondet callerKeepsTime = Set(false, true).oneOf()
    nondet signals = Set(false, true).oneOf()
    nondet clock = Set(OfPlatform, OfApplication, Both).oneOf()
    any {
      start({ threads: threads, callerKeepsTime: callerKeepsTime, signals: signals, clock: clock }),
      extend,
      release,
    }
  }

  // fraktor-added: negative control, the signals give the scheduler of the system a thread
  // though the caller keeps the time.
  action mutantSignalsOutrankTheCaller: bool = all {
    state.system == Absent,
    state' = started(state, SIGNALS_BESIDE_THE_CALLER, OnThread),
  }

  // fraktor-added: negative control, the same for the scheduler of an extension.
  action mutantExtensionOutranksTheCaller: bool = all {
    state.system != Absent,
    state.extension == Absent,
    state.scene.callerKeepsTime,
    state' = extended(state, OnThread),
  }

  // fraktor-added: negative control, the clock of the application counts as the one of the
  // platform.
  action mutantThreadSleepsOnAnotherClock: bool = all {
    state.system == Absent,
    state' = started(state, CLOCK_WITHOUT_SIGNALS, OnThread),
  }

  // fraktor-added: negative control, the clock of the application takes the thread away
  // though there are signals.
  action mutantClockTakesTheThread: bool = all {
    state.system == Absent,
    state' = started(state, CLOCK_WITH_SIGNALS, ByCaller),
  }

  // fraktor-added: negative control, an extension leaves its scheduler to the caller beside
  // one with a thread.
  action mutantExtensionHasNoThread: bool = all {
    state.system == OnThread,
    state.extension == Absent,
    state' = extended(state, ByCaller),
  }

  // fraktor-added: the walks of `mutantSignalsOutrankTheCaller`.
  action mutantStepSignalsOutrankTheCaller: bool = any { step, mutantSignalsOutrankTheCaller }

  // fraktor-added: the walks of `mutantExtensionOutranksTheCaller`.
  action mutantStepExtensionOutranksTheCaller: bool = any { step, mutantExtensionOutranksTheCaller }

  // fraktor-added: the walks of `mutantThreadSleepsOnAnotherClock`.
  action mutantStepThreadSleepsOnAnotherClock: bool = any { step, mutantThreadSleepsOnAnotherClock }

  // fraktor-added: the walks of `mutantClockTakesTheThread`.
  action mutantStepClockTakesTheThread: bool = any { step, mutantClockTakesTheThread }

  // fraktor-added: the walks of `mutantExtensionHasNoThread`.
  action mutantStepExtensionHasNoThread: bool = any { step, mutantExtensionHasNoThread }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:176-187
  val extensionFollowsTheSystem: bool = state.extension == Absent or state.extension == state.system

  // fraktor-added: the promises about threads, and that both schedulers go by one rule.
  val invariant: bool = contractHolds(state.seen) and extensionFollowsTheSystem

  // fraktor-added: the caller keeps the time of both schedulers.
  run callerKeepsTheTimeTest = init
    .then(start(SIGNALS_BESIDE_THE_CALLER)).expect(state.system == ByCaller and invariant)
    .then(extend).expect(state.extension == ByCaller and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267-373
  run schedulersHaveThreadsTest = init
    .then(start(CLOCK_WITH_SIGNALS)).expect(state.system == OnThread and invariant)
    .then(extend).expect(state.extension == OnThread and invariant)

  // fraktor-added: without signals the clock of the application has nobody to wait for it.
  run clockWithoutSignalsTest = init
    .then(start(CLOCK_WITHOUT_SIGNALS)).then(extend)
    .expect(state.system == ByCaller and state.extension == ByCaller and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantSignalsOutrankTheCallerTest = init
    .then(mutantSignalsOutrankTheCaller).expect(state.seen.movedBehindCaller and not(invariant))

  // fraktor-added: the negative control breaks the first promise.
  run mutantExtensionOutranksTheCallerTest = init
    .then(start(SIGNALS_BESIDE_THE_CALLER)).then(mutantExtensionOutranksTheCaller)
    .expect(state.seen.movedBehindCaller and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantThreadSleepsOnAnotherClockTest = init
    .then(mutantThreadSleepsOnAnotherClock).expect(state.seen.impossible and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantClockTakesTheThreadTest = init
    .then(mutantClockTakesTheThread).expect(state.seen.left and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantExtensionHasNoThreadTest = init
    .then(start(CLOCK_WITH_SIGNALS)).then(mutantExtensionHasNoThread)
    .expect(state.seen.left and not(invariant))
}
