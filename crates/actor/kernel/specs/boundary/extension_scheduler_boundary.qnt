// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// An extension that needs a tick of a certain length uses the scheduler of the system
// when that one ticks at least as often. Otherwise it has a dedicated scheduler (#3274).
// It closes only what it owns, and learns from `close` itself when a tick outlasts the
// shutdown timeout, whatever the filter of its log says (#4007).
//
// | spec | Rust |
// |---|---|
// | `start` | `WeakActorSystem::start_extension_scheduler` in a new system |
// | `startWithHeldTick` | the same, and a task holds the thread of the dedicated scheduler |
// | `passTime` | the clock moves, and the system is driven |
// | `close` | `ExtensionScheduler::close` |
// | `endSystem` | `ActorSystem::terminate` |
// | `release` | the drop of the extension's scheduler and of the system |
//
// The boundary offers no threads, so the driver of the system moves both wheels by hand.
// Only a wheel with a thread can be in a tick when it is closed. So after
// `startWithHeldTick` the boundary offers threads, and the walk lets no time pass.
//
// The replay is crates/actor/bundle/tests/extension_scheduler_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:168-205, cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:498-519, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-218
// spec: no counterpart.
// Differences: none. Without threads a dedicated scheduler moves when the system is
// driven, as the one of the system does (docs/pekko-differences/1513-no-wait-signal-scheduler.yaml).
module extension_scheduler_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { tooCoarse: bool, needless: bool, systemClosed: bool, leftOpen: bool, wrongAnswer: bool }

  // fraktor-added: no extension has asked for a scheduler.
  pure val initial: Contract = {
    tooCoarse: false,
    needless: false,
    systemClosed: false,
    leftOpen: false,
    wrongAnswer: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:169
  pure def startEnds(c: Contract, systemIsCoarser: bool, isDedicated: bool): Contract = {
    ...c,
    tooCoarse: c.tooCoarse or (systemIsCoarser and not(isDedicated)),
    needless: c.needless or (not(systemIsCoarser) and isDedicated),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:192
  pure def closeEnds(c: Contract, isDedicated: bool, extensionOpen: bool, closedTheSystem: bool): Contract = {
    ...c,
    systemClosed: c.systemClosed or closedTheSystem,
    leftOpen: c.leftOpen or (isDedicated and extensionOpen),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  pure def closeAnswers(c: Contract, tickHeld: bool, callerLearnsOfTimeout: bool): Contract = {
    ...c,
    wrongAnswer: c.wrongAnswer or tickHeld != callerLearnsOfTimeout,
  }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool =
    not(c.tooCoarse or c.needless or c.systemClosed or c.leftOpen or c.wrongAnswer)
}

module extension_scheduler_boundary {
  import extension_scheduler_rules as contract
  import extension_scheduler_rules.contractHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:169
  type SystemTick = Finer | Same | Coarser

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:168-205
  type Extension = Absent | Delegates | Dedicated

  // fraktor-added: what the filter of the log that the extension gives its scheduler does
  // with an error.
  type ErrorFilter = Passes | Refuses

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  type CloseAnswer = NotAsked | Succeeded | TimedOut

  // fraktor-added: one record. The `Open` fields say which scheduler takes tasks, and the
  // `Ran` fields which of them ran its task when time passed last. `tickHeld` says that a
  // task holds the thread of the dedicated scheduler for longer than the shutdown timeout.
  type State = {
    extension: Extension,
    extensionOpen: bool,
    systemOpen: bool,
    extensionRan: bool,
    systemRan: bool,
    errorFilter: ErrorFilter,
    tickHeld: bool,
    closeAnswer: CloseAnswer,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no extension has asked for a scheduler.
  pure val initial: State = {
    extension: Absent,
    extensionOpen: false,
    systemOpen: false,
    extensionRan: false,
    systemRan: false,
    errorFilter: Passes,
    tickHeld: false,
    closeAnswer: NotAsked,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:169
  pure def extensionFor(tick: SystemTick): Extension = if (tick == Coarser) Dedicated else Delegates

  // fraktor-added: the extension has the scheduler `extension` in a new system.
  pure def started(s: State, tick: SystemTick, extension: Extension): State = {
    extension: extension,
    extensionOpen: true,
    systemOpen: true,
    extensionRan: false,
    systemRan: false,
    errorFilter: Passes,
    tickHeld: false,
    closeAnswer: NotAsked,
    seen: contract::startEnds(s.seen, tick == Coarser, extension == Dedicated),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-199
  pure def answerFor(s: State): CloseAnswer = if (s.tickHeld and s.extensionOpen) TimedOut else Succeeded

  // fraktor-added: the extension has closed its scheduler, which left the two schedulers
  // and the caller as given.
  pure def closed(s: State, extensionOpen: bool, systemOpen: bool, answer: CloseAnswer): State = {
    ...s,
    extensionOpen: extensionOpen,
    systemOpen: systemOpen,
    extensionRan: false,
    systemRan: false,
    closeAnswer: answer,
    seen: contract::closeAnswers(
      contract::closeEnds(s.seen, s.extension == Dedicated, extensionOpen, s.systemOpen and not(systemOpen)),
      s.tickHeld and s.extensionOpen,
      answer == TimedOut,
    ),
  }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:168-205
  action start(tick: SystemTick): bool = all {
    state.extension == Absent,
    state' = started(state, tick, extensionFor(tick)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action startWithHeldTick(ofErrors: ErrorFilter): bool = all {
    state.extension == Absent,
    state' = { ...started(state, Coarser, extensionFor(Coarser)), errorFilter: ofErrors, tickHeld: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action passTime: bool = all {
    state.systemOpen,
    not(state.tickHeld),
    state' = { ...state, extensionRan: state.extensionOpen, systemRan: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:192
  action close: bool = all {
    state.extension != Absent,
    state' = closed(state, state.extension == Delegates and state.systemOpen, state.systemOpen, answerFor(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1193-1196
  action endSystem: bool = all {
    state.systemOpen,
    state' = {
      ...state,
      extensionOpen: state.extensionOpen and state.extension == Dedicated,
      systemOpen: false,
      extensionRan: false,
      systemRan: false,
    },
  }

  // fraktor-added: the owner lets both go.
  action release: bool = all {
    state.extension != Absent,
    state' = { ...initial, seen: state.seen },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet tick = Set(Finer, Same, Coarser).oneOf()
    nondet ofErrors = Set(Passes, Refuses).oneOf()
    any { start(tick), startWithHeldTick(ofErrors), passTime, close, endSystem, release }
  }

  // fraktor-added: negative control, the extension gets a scheduler that ticks too seldom.
  action mutantStartDelegatesToACoarseScheduler: bool = all {
    state.extension == Absent,
    state' = started(state, Coarser, Delegates),
  }

  // fraktor-added: negative control, a second scheduler starts though the one of the system
  // would do.
  action mutantStartDedicatesBesideAFineScheduler: bool = all {
    state.extension == Absent,
    state' = started(state, Same, Dedicated),
  }

  // fraktor-added: negative control, the extension closes the scheduler of the system.
  action mutantCloseEndsTheSystemScheduler: bool = all {
    state.extension == Delegates,
    state.systemOpen,
    state' = closed(state, false, false, Succeeded),
  }

  // fraktor-added: negative control, the dedicated scheduler outlives its close.
  action mutantCloseKeepsTheDedicatedScheduler: bool = all {
    state.extension == Dedicated,
    state.extensionOpen,
    state' = closed(state, true, state.systemOpen, answerFor(state)),
  }

  // fraktor-added: negative control, the refusing filter swallows the timeout (#4007).
  action mutantRefusedTimeoutIsLost: bool = all {
    state.extensionOpen,
    state.tickHeld,
    state.errorFilter == Refuses,
    state' = closed(state, false, state.systemOpen, Succeeded),
  }

  // fraktor-added: negative control, a second close reports the timeout once more.
  action mutantTimeoutIsReportedAgain: bool = all {
    not(state.extensionOpen),
    state.tickHeld,
    state.closeAnswer == TimedOut,
    state' = closed(state, false, state.systemOpen, TimedOut),
  }

  // fraktor-added: the walks of `mutantStartDelegatesToACoarseScheduler`.
  action mutantStepStartDelegatesToACoarseScheduler: bool = any { step, mutantStartDelegatesToACoarseScheduler }

  // fraktor-added: the walks of `mutantStartDedicatesBesideAFineScheduler`.
  action mutantStepStartDedicatesBesideAFineScheduler: bool = any { step, mutantStartDedicatesBesideAFineScheduler }

  // fraktor-added: the walks of `mutantCloseEndsTheSystemScheduler`.
  action mutantStepCloseEndsTheSystemScheduler: bool = any { step, mutantCloseEndsTheSystemScheduler }

  // fraktor-added: the walks of `mutantCloseKeepsTheDedicatedScheduler`.
  action mutantStepCloseKeepsTheDedicatedScheduler: bool = any { step, mutantCloseKeepsTheDedicatedScheduler }

  // fraktor-added: the walks of `mutantRefusedTimeoutIsLost`.
  action mutantStepRefusedTimeoutIsLost: bool = any { step, mutantRefusedTimeoutIsLost }

  // fraktor-added: the walks of `mutantTimeoutIsReportedAgain`.
  action mutantStepTimeoutIsReportedAgain: bool = any { step, mutantTimeoutIsReportedAgain }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:189-204
  val delegateFollowsTheSystem: bool =
    state.extension == Delegates implies state.extensionOpen == state.systemOpen

  // fraktor-added: only an open scheduler runs a task.
  val onlyAnOpenSchedulerRuns: bool =
    (state.extensionRan implies state.extensionOpen) and (state.systemRan implies state.systemOpen)

  // fraktor-added: only a dedicated scheduler is held.
  val onlyADedicatedOneIsHeld: bool = state.tickHeld implies state.extension == Dedicated

  // fraktor-added: the promises to the extension, and what they rest on.
  val invariant: bool = and {
    contractHolds(state.seen),
    delegateFollowsTheSystem,
    onlyAnOpenSchedulerRuns,
    onlyADedicatedOneIsHeld,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:189-204
  run closeLeavesTheSystemSchedulerTest = init
    .then(start(Same)).expect(state.extension == Delegates and invariant)
    .then(close).then(passTime).expect(state.extensionRan and state.systemRan and invariant)
    .then(endSystem).expect(not(state.extensionOpen) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:169-187
  run closeEndsTheDedicatedSchedulerTest = init
    .then(start(Coarser)).then(passTime).expect(state.extensionRan and state.systemRan and invariant)
    .then(close).then(close).then(passTime)
    .expect(not(state.extensionRan) and state.systemRan and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:498-519
  run theEndOfTheSystemLeavesTheDedicatedSchedulerTest = init
    .then(start(Coarser)).then(endSystem).expect(state.extensionOpen and invariant)
    .then(close).expect(not(state.extensionOpen) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-199
  run aLateCloseUnderARefusingFilterReturnsTheTimeoutTest = init
    .then(startWithHeldTick(Refuses))
    .then(close).expect(state.closeAnswer == TimedOut and not(state.extensionOpen) and state.systemOpen and invariant)
    .then(close).expect(state.closeAnswer == Succeeded and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantStartDelegatesToACoarseSchedulerTest = init
    .then(mutantStartDelegatesToACoarseScheduler).expect(state.seen.tooCoarse and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantStartDedicatesBesideAFineSchedulerTest = init
    .then(mutantStartDedicatesBesideAFineScheduler).expect(state.seen.needless and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantCloseEndsTheSystemSchedulerTest = init
    .then(start(Finer)).then(mutantCloseEndsTheSystemScheduler)
    .expect(state.seen.systemClosed and not(invariant))

  // fraktor-added: the negative control breaks the fourth promise.
  run mutantCloseKeepsTheDedicatedSchedulerTest = init
    .then(start(Coarser)).then(mutantCloseKeepsTheDedicatedScheduler)
    .expect(state.seen.leftOpen and not(invariant))

  // fraktor-added: the negative control breaks the fifth promise.
  run mutantRefusedTimeoutIsLostTest = init
    .then(startWithHeldTick(Refuses)).then(mutantRefusedTimeoutIsLost)
    .expect(state.seen.wrongAnswer and not(invariant))

  // fraktor-added: the negative control breaks the fifth promise with a timeout too many.
  run mutantTimeoutIsReportedAgainTest = init
    .then(startWithHeldTick(Passes)).then(close).then(mutantTimeoutIsReportedAgain)
    .expect(state.seen.wrongAnswer and not(invariant))
}
