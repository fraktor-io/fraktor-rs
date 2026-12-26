// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The clock check in the creation of an actor system (#3053), for one boundary that
// its caller keeps. The caller configures the sources of a clock, asks for a system,
// and lets the system go. After a refusal the same boundary can be used again.
//
// | spec | Rust |
// |---|---|
// | `configure` | the caller, with `ShardBoundary::monotonic_time`, `ClockSetup` and `SchedulerSetup` |
// | `create` | `ActorSystem::try_with_setup`, with `ClockVerdict::decide` in `require_clock` |
// | `release` | `ActorSystem::terminate` and the drop of the system |
//
// The platform offers threads and something to wait on, so the default scheduler
// starts its thread. A scheduler from a `SchedulerSetup` takes its place, and no
// thread starts then.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a refused
// creation returns early and drops what it has built. A value that is not dropped
// shows as a reference to the boundary (`isHeld`). The check runs before any
// callback of the caller but the filter of the logging settings, and under no lock.
//
// The replay is crates/actor/bundle/tests/system_clock_requirement_mbt_test.rs.
//
// Pekko: no counterpart.
module system_clock_requirement_impl {
  import system_clock_requirement_rules as contract from "../boundary/system_clock_requirement_boundary"

  // fraktor-added: every source from which a system can have its clock.
  pure val SOURCES = Set(BoundaryClock, ClockSetup, SchedulerSetup)

  // fraktor-added: where a system can have its clock from.
  type ClockSource = BoundaryClock | ClockSetup | SchedulerSetup

  // fraktor-added: `ClockVerdict` of the kernel domain.
  type Verdict = Accept | Refuse

  // fraktor-added: what the caller has: nothing yet, a system, or the error.
  type System = NoSystem | Running | Failed

  // fraktor-added: one record. `threads` counts the threads of the system, and
  // `isHeld` says whether somebody but the caller holds the boundary.
  type State = {
    sources: Set[ClockSource],
    system: System,
    threads: int,
    isHeld: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a boundary without a clock, and no setup.
  pure val initial: State =
    { sources: Set(), system: NoSystem, threads: 0, isHeld: false, seen: contract::initial }

  // fraktor-added: `ClockVerdict::decide`.
  pure def clockVerdict(hasBoundaryClock: bool, hasClockSetup: bool, hasSchedulerSetup: bool): Verdict =
    if (hasBoundaryClock or hasClockSetup or hasSchedulerSetup) Accept else Refuse

  // fraktor-added: the threads that the scheduler of a new system starts.
  pure def schedulerThreads(sources: Set[ClockSource]): int =
    if (sources.contains(SchedulerSetup)) 0 else 1

  // fraktor-added: the caller gets a system, which holds the boundary.
  pure def started(s: State): State = {
    val threads = schedulerThreads(s.sources)
    {
      ...s,
      system: Running,
      threads: threads,
      isHeld: true,
      seen: contract::creationEnds(s.seen, contract::Created, s.sources != Set(), threads, true),
    }
  }

  // fraktor-added: the caller gets the error, and `threads` and `isHeld` are what stays.
  pure def refused(s: State, threads: int, isHeld: bool): State = {
    ...s,
    system: Failed,
    threads: threads,
    isHeld: isHeld,
    seen: contract::creationEnds(s.seen, contract::Refused, s.sources != Set(), threads, isHeld),
  }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // fraktor-added: the caller chooses the sources of the clock for the next system.
  action configure(sources: Set[ClockSource]): bool = all {
    state.system != Running,
    state' = { ...state, sources: sources, system: NoSystem },
  }

  // fraktor-added: the caller asks for a system.
  action create: bool = all {
    state.system != Running,
    state' = match clockVerdict(
      state.sources.contains(BoundaryClock),
      state.sources.contains(ClockSetup),
      state.sources.contains(SchedulerSetup)
    ) {
      | Accept => started(state)
      | Refuse => refused(state, 0, false)
    },
  }

  // fraktor-added: the caller ends the system and drops it.
  action release: bool = all {
    state.system == Running,
    state' = { ...state, system: NoSystem, threads: 0, isHeld: false },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet sources = SOURCES.powerset().oneOf()
    any { configure(sources), create, release }
  }

  // fraktor-added: negative control, a system starts although it has no clock.
  action mutantCreateWithoutClock: bool = all {
    state.system != Running,
    state.sources == Set(),
    state' = started(state),
  }

  // fraktor-added: negative control, a clock from a setup is not enough.
  action mutantCreateAsksTheBoundaryAlone: bool = all {
    state.system != Running,
    state.sources != Set(),
    not(state.sources.contains(BoundaryClock)),
    state' = refused(state, 0, false),
  }

  // fraktor-added: negative control, the refusal comes after the start of the thread.
  action mutantRefusalLeavesTheThread: bool = all {
    state.system != Running,
    state.sources == Set(),
    state' = refused(state, 1, false),
  }

  // fraktor-added: negative control, the refusal does not drop what the start has built.
  action mutantRefusalHoldsTheBoundary: bool = all {
    state.system != Running,
    state.sources == Set(),
    state' = refused(state, 0, true),
  }

  // fraktor-added: the walks of `mutantCreateWithoutClock`.
  action mutantStepCreateWithoutClock: bool = any { step, mutantCreateWithoutClock }

  // fraktor-added: the walks of `mutantCreateAsksTheBoundaryAlone`.
  action mutantStepCreateAsksTheBoundaryAlone: bool = any { step, mutantCreateAsksTheBoundaryAlone }

  // fraktor-added: the walks of `mutantRefusalLeavesTheThread`.
  action mutantStepRefusalLeavesTheThread: bool = any { step, mutantRefusalLeavesTheThread }

  // fraktor-added: the walks of `mutantRefusalHoldsTheBoundary`.
  action mutantStepRefusalHoldsTheBoundary: bool = any { step, mutantRefusalHoldsTheBoundary }

  // fraktor-added: only a running system has threads or holds the boundary.
  val nothingStaysWithoutSystem: bool =
    state.system != Running implies (state.threads == 0 and not(state.isHeld))

  // fraktor-added: a running system has a source of a clock.
  val runningSystemHasClock: bool = state.system == Running implies state.sources != Set()

  // fraktor-added: the promises to the caller, and what they rest on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    nothingStaysWithoutSystem,
    runningSystemHasClock,
  }

  // fraktor-added: a refused boundary starts a system once a clock is there.
  run aRefusedBoundaryIsUsedAgainTest = init
    .then(create).expect(state.system == Failed and state.threads == 0 and not(state.isHeld) and invariant)
    .then(configure(Set(BoundaryClock))).then(create)
    .expect(state.system == Running and state.threads == 1 and state.isHeld and invariant)
    .then(release).expect(state.threads == 0 and not(state.isHeld) and invariant)
    .then(configure(Set())).then(create).expect(state.system == Failed and invariant)

  // fraktor-added: a `ClockSetup` alone is enough.
  run aClockSetupIsEnoughTest = init
    .then(configure(Set(ClockSetup))).then(create)
    .expect(state.system == Running and state.threads == 1 and invariant)

  // fraktor-added: a `SchedulerSetup` alone is enough, and its scheduler needs no thread of the system.
  run aSchedulerSetupIsEnoughTest = init
    .then(configure(Set(SchedulerSetup))).then(create)
    .expect(state.system == Running and state.threads == 0 and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantCreateWithoutClockTest = init
    .then(mutantCreateWithoutClock).expect(state.seen.startedWithoutClock and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantCreateAsksTheBoundaryAloneTest = init
    .then(configure(Set(ClockSetup))).then(mutantCreateAsksTheBoundaryAlone)
    .expect(state.seen.refusedWithClock and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantRefusalLeavesTheThreadTest = init
    .then(mutantRefusalLeavesTheThread).expect(state.seen.refusalLeftThread and not(invariant))

  // fraktor-added: the negative control breaks the fourth promise.
  run mutantRefusalHoldsTheBoundaryTest = init
    .then(mutantRefusalHoldsTheBoundary).expect(state.seen.refusalLeftReference and not(invariant))
}
