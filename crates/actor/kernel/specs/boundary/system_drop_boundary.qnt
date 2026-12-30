// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How a system ends when its owner drops it, and who ends it then.
//
// Pekko ends a system with `close`, or with the `Using` that calls it. That starts the end and waits,
// and every thread of the JVM may wait. Here the owner may be a task of an async runtime, which would
// stop the very tasks that an actor needs to stop. So the drop waits only on a thread that its host
// controls. Everywhere else the system goes on without its owner, holds itself until it has ended, and
// lets go of everything when nobody can end it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1006-1011, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093-1115, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1141, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:455-491
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:339-351
// Differences: `close` waits on every thread, a drop only where it may (docs/pekko-differences/2778-drop-of-a-system.yaml).
module system_drop_rules {
  // fraktor-added: when the `postStop` of the actor ran, seen from the drop.
  type Stopped = AtWork | BeforeDrop | InsideDrop | AfterDrop

  // fraktor-added: what can be seen of a system and its owner.
  type Contract = {
    ownerGone: bool,
    ownerMayWait: bool,
    ownerRunsOthers: bool,
    returned: bool,
    hasRunner: bool,
    actorIsHeld: bool,
    kept: bool,
    stopped: Stopped,
    completed: bool,
    rootFailed: bool,
  }

  // fraktor-added: an owner that others may need never waits, or both would wait for ever.
  pure def ownerNeverWaitsOnSelf(c: Contract): bool =
    c.ownerGone and not(c.ownerMayWait) implies c.returned

  // fraktor-added: a system without an owner is kept only while an actor of it is still at work and someone runs it.
  pure def noStrandedSystem(c: Contract): bool =
    c.ownerGone and c.kept implies c.hasRunner and c.actorIsHeld

  // fraktor-added: an owner that runs the tasks of others runs no code of the actors in its drop.
  pure def noCallbackInsideRuntime(c: Contract): bool =
    c.ownerRunsOthers implies c.stopped != InsideDrop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  pure def rootFailureStaysOpen(c: Contract): bool = c.rootFailed implies not(c.completed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1031-1033
  pure def nothingIsLeftOnceCompleted(c: Contract): bool = c.completed implies not(c.kept) and not(c.actorIsHeld)

  // fraktor-added: the promises together.
  pure def contractHolds(c: Contract): bool = and {
    ownerNeverWaitsOnSelf(c),
    noStrandedSystem(c),
    noCallbackInsideRuntime(c),
    rootFailureStaysOpen(c),
    nothingIsLeftOnceCompleted(c),
  }
}

module system_drop_boundary {
  import system_drop_rules.*

  // fraktor-added: a scene for the state before the first system.
  pure val PLAIN: Scene =
    { runner: Caller, threads: Starting, home: PlainThread, workers: OneWorker, limit: NeverPasses }

  // fraktor-added: who runs the actors: threads of the dispatchers, or whoever calls into the system.
  type Runner = Pool | Caller

  // fraktor-added: whether the boundary starts a thread for the end of a system that no pool runs.
  type Threads = Starting | Refusing

  // fraktor-added: where the owner drops the system. Only `OwnThread` is known to its host as a thread that may wait.
  type Home = PlainThread | Unwinding | InBlockOn | InTask | UnwindingTask | InReceive | OwnThread

  // fraktor-added: how many workers the runtime of the owner has.
  type Workers = OneWorker | TwoWorkers

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:1305-1309
  type Limit = NeverPasses | PassesFirst

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1006-1011
  type Stage = ProviderStage | LoggerStage | ExtensionStage

  // fraktor-added: where a system is on its way.
  type Phase = Unstarted | StartFailed | Running | Dropped

  // fraktor-added: where a system runs, and what the owner chose for it.
  type Scene = { runner: Runner, threads: Threads, home: Home, workers: Workers, limit: Limit }

  // fraktor-added: the scene, and what is seen of the system. `held` is an actor whose `postStop` waits for a task of the same runtime.
  type State = {
    scene: Scene,
    phase: Phase,
    held: bool,
    rootFailed: bool,
    returned: bool,
    stopped: Stopped,
    completed: bool,
    kept: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    scene: PLAIN,
    phase: Unstarted,
    held: false,
    rootFailed: false,
    returned: false,
    stopped: AtWork,
    completed: false,
    kept: false,
  }

  // fraktor-added: a thread that polls the tasks of a runtime.
  pure def isInRuntime(home: Home): bool = Set(InBlockOn, InTask, UnwindingTask).contains(home)

  // fraktor-added: the owner runs a task or an actor, which others may wait for.
  pure def runsOthers(home: Home): bool = isInRuntime(home) or home == InReceive

  // fraktor-added: no pool runs the system, and the owner must not run it either, so only a thread of the boundary can.
  pure def needsThread(scene: Scene): bool = scene.runner == Caller and runsOthers(scene.home)

  // fraktor-added: what the rules see of the state.
  pure def view(s: State): Contract = {
    ownerGone: s.phase == Dropped or s.phase == StartFailed,
    ownerMayWait: s.scene.home == OwnThread,
    ownerRunsOthers: runsOthers(s.scene.home),
    returned: s.returned,
    hasRunner: s.scene.runner == Pool or (needsThread(s.scene) and s.scene.threads == Starting),
    actorIsHeld: s.held,
    kept: s.kept,
    stopped: s.stopped,
    completed: s.completed,
    rootFailed: s.rootFailed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1135
  pure def ended(s: State, stopped: Stopped): State =
    { ...s, returned: true, stopped: stopped, completed: true, kept: false, held: false }

  // fraktor-added: the drop of a system that a pool runs. The wait of an owner that may wait ends with the end or with the limit.
  pure def leftToThePool(s: State): State =
    if (s.held) {
      ...s,
      kept: true,
      returned: not(s.scene.home == OwnThread and s.scene.limit == NeverPasses),
    }
    else ended(s, AfterDrop)

  // fraktor-added: the drop of a system that no pool runs. A refused thread leaves only the forced release, which
  // completes the termination without the `postStop` of the actors.
  pure def leftToTheCaller(s: State): State =
    if (not(needsThread(s.scene))) ended(s, InsideDrop)
    else match s.scene.threads {
      | Refusing => ended(s, AtWork)
      | Starting => if (s.held) { ...s, returned: true, kept: true } else ended(s, AfterDrop)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1137-1141
  pure def dropped(s: State): State = {
    pure val left = { ...s, phase: Dropped }
    if (s.rootFailed) { ...left, returned: true }
    else match s.scene.runner {
      | Pool => leftToThePool(left)
      | Caller => leftToTheCaller(left)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:277-284
  action startIn(scene: Scene): bool = all {
    state.phase == Unstarted,
    state' = { ...state, scene: scene, phase: Running },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1110-1114
  action failStartIn(scene: Scene, stage: Stage): bool = all {
    state.phase == Unstarted,
    scene.home != InReceive,
    state' = { ...state, scene: scene, phase: StartFailed, returned: true },
  }

  // fraktor-added: an actor goes to work that it ends only with the help of the runtime. An owner that runs the actors itself could not help it.
  action hold: bool = all {
    state.phase == Running,
    not(state.held),
    not(state.rootFailed),
    state.scene.runner == Pool or (isInRuntime(state.scene.home) and state.scene.threads == Starting),
    state' = { ...state, held: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  action failRoot: bool = all {
    state.phase == Running,
    not(state.held),
    not(state.rootFailed),
    state.scene.home != InReceive,
    state' = { ...state, rootFailed: true, stopped: BeforeDrop },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:345-351
  action dropSystem: bool = all { state.phase == Running, state' = dropped(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  action letGo: bool = all {
    state.phase == Dropped,
    state.held,
    state' = ended(state, AfterDrop),
  }

  // fraktor-added: nothing is left to do.
  action rest: bool = all {
    state.phase == StartFailed or (state.phase == Dropped and not(state.held)),
    state' = state,
  }

  // fraktor-added: any scene.
  action start: bool = {
    nondet runner = Set(Pool, Caller).oneOf()
    nondet threads = Set(Starting, Refusing).oneOf()
    nondet home = Set(PlainThread, Unwinding, InBlockOn, InTask, UnwindingTask, InReceive, OwnThread).oneOf()
    nondet workers = Set(OneWorker, TwoWorkers).oneOf()
    nondet limit = Set(NeverPasses, PassesFirst).oneOf()
    startIn({ runner: runner, threads: threads, home: home, workers: workers, limit: limit })
  }

  // fraktor-added: any scene in which a caller creates a system.
  action failStart: bool = {
    nondet runner = Set(Pool, Caller).oneOf()
    nondet threads = Set(Starting, Refusing).oneOf()
    nondet home = Set(PlainThread, Unwinding, InBlockOn, InTask, UnwindingTask, OwnThread).oneOf()
    nondet workers = Set(OneWorker, TwoWorkers).oneOf()
    nondet stage = Set(ProviderStage, LoggerStage, ExtensionStage).oneOf()
    failStartIn({ runner: runner, threads: threads, home: home, workers: workers, limit: NeverPasses }, stage)
  }

  // fraktor-added: a system on threads of its own, and an owner whose thread no host knows as one that may wait.
  action startPooled: bool = {
    nondet runner = Set(Pool).oneOf()
    nondet threads = Set(Starting).oneOf()
    nondet home = Set(PlainThread, Unwinding, InBlockOn, InTask, UnwindingTask, InReceive).oneOf()
    nondet workers = Set(OneWorker, TwoWorkers).oneOf()
    nondet limit = Set(NeverPasses, PassesFirst).oneOf()
    startIn({ runner: runner, threads: threads, home: home, workers: workers, limit: limit })
  }

  // fraktor-added: the failed start of such a system.
  action failStartPooled: bool = {
    nondet runner = Set(Pool).oneOf()
    nondet threads = Set(Starting).oneOf()
    nondet home = Set(PlainThread, Unwinding, InBlockOn, InTask, UnwindingTask).oneOf()
    nondet workers = Set(OneWorker, TwoWorkers).oneOf()
    nondet stage = Set(ProviderStage, LoggerStage, ExtensionStage).oneOf()
    failStartIn({ runner: runner, threads: threads, home: home, workers: workers, limit: NeverPasses }, stage)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, failStart, hold, failRoot, dropSystem, letGo, rest }

  // fraktor-added: the walks of a system on threads of its own, for a host that cannot tell a plain thread from a task.
  action stepPooled: bool = any { startPooled, failStartPooled, hold, failRoot, dropSystem, letGo, rest }

  // fraktor-added: negative control, a worker waits for a `postStop` that only its own runtime can let go.
  action mutantWaitInRuntime: bool = all {
    state.phase == Running,
    state.held,
    isInRuntime(state.scene.home),
    state' = { ...dropped(state), returned: false },
  }

  // fraktor-added: negative control, a system whose thread was refused still holds itself.
  action mutantRefusedJobKeepsSystem: bool = all {
    state.phase == Running,
    not(state.rootFailed),
    needsThread(state.scene),
    state.scene.threads == Refusing,
    state' = { ...dropped(state), kept: true },
  }

  // fraktor-added: negative control, the task that drops the system runs its actors.
  action mutantStopInsideRuntime: bool = all {
    state.phase == Running,
    not(state.held),
    not(state.rootFailed),
    state.scene.runner == Caller,
    state.scene.threads == Starting,
    isInRuntime(state.scene.home),
    state' = ended({ ...state, phase: Dropped }, InsideDrop),
  }

  // fraktor-added: negative control, the drop completes a termination that a failure of `/` left open.
  action mutantRootFailureCompletes: bool = all {
    state.phase == Running,
    state.rootFailed,
    state' = { ...dropped(state), completed: true },
  }

  // fraktor-added: negative control, a system whose start failed stays behind.
  action mutantFailedStartKeepsSystem: bool = {
    nondet runner = Set(Pool, Caller).oneOf()
    nondet stage = Set(LoggerStage, ExtensionStage).oneOf()
    all {
      state.phase == Unstarted,
      Set(LoggerStage, ExtensionStage).contains(stage),
      state' = { ...initial, scene: { ...PLAIN, runner: runner, home: InTask }, phase: StartFailed, returned: true, kept: true },
    }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepWaitInRuntime: bool = any { step, mutantWaitInRuntime }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRefusedJobKeepsSystem: bool = any { step, mutantRefusedJobKeepsSystem }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStopInsideRuntime: bool = any { step, mutantStopInsideRuntime }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRootFailureCompletes: bool = any { step, mutantRootFailureCompletes }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFailedStartKeepsSystem: bool = any { step, mutantFailedStartKeepsSystem }

  // fraktor-added: walks of a system on threads of its own that may take the mutant.
  action mutantStepPooledWaitInRuntime: bool = any { stepPooled, mutantWaitInRuntime }

  // fraktor-added: walks of a system on threads of its own that may take the mutant.
  action mutantStepPooledRootFailureCompletes: bool = any { stepPooled, mutantRootFailureCompletes }

  // fraktor-added: the contract of the system and its owner.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: a dropped system ends once no actor of it is held, unless a failure of `/` left its end open.
  val invariant: bool = and {
    contractKept,
    state.phase == Dropped and not(state.held) and not(state.rootFailed) implies state.completed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:345-351
  run dropOnPlainThreadTest = init
    .then(startIn(PLAIN)).then(dropSystem)
    .expect(state.completed and state.stopped == InsideDrop and not(state.kept) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:339-343
  run waitingDropTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: OwnThread })).then(hold).then(dropSystem)
    .expect(not(state.returned) and state.kept and invariant)
    .then(letGo).expect(state.returned and state.completed and not(state.kept) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1139-1140
  run limitPassesTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: OwnThread, limit: PassesFirst })).then(hold).then(dropSystem)
    .expect(state.returned and state.kept and not(state.completed) and invariant)
    .then(letGo).expect(state.completed and not(state.kept) and invariant)

  // fraktor-added: a task leaves a held system to the pool, and the runtime lets it go afterwards.
  run taskHandsOverToPoolTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: InTask })).then(hold).then(dropSystem)
    .expect(state.returned and state.kept and invariant)
    .then(letGo).expect(state.completed and state.stopped == AfterDrop and not(state.kept) and invariant)

  // fraktor-added: a task leaves a system that no pool runs to a thread of the boundary.
  run taskHandsOverToThreadTest = init
    .then(startIn({ ...PLAIN, home: InBlockOn })).then(hold).then(dropSystem)
    .expect(state.returned and state.kept and invariant)
    .then(letGo).expect(state.completed and state.stopped == AfterDrop and invariant)

  // fraktor-added: a refused thread leaves nothing behind, and no code of the actors runs.
  run refusedThreadTest = init
    .then(startIn({ ...PLAIN, home: InTask, threads: Refusing })).then(dropSystem)
    .expect(state.returned and state.stopped == AtWork and state.completed and not(state.kept) and invariant)

  // fraktor-added: an actor that drops its own system does not wait for itself.
  run dropInReceiveTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: InReceive })).then(hold).then(dropSystem)
    .expect(state.returned and state.kept and invariant)
    .then(letGo).expect(state.completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:478-481
  run rootFailureTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: InTask })).then(failRoot).then(dropSystem)
    .expect(not(state.completed) and not(state.kept) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1110-1114
  run failedStartTest = init
    .then(failStartIn({ ...PLAIN, runner: Pool, home: InTask }, LoggerStage))
    .expect(state.returned and not(state.kept) and invariant)

  // fraktor-added: the walks of a system on threads of its own keep the invariant and end.
  run pooledWalkTest = init.then(startPooled).then(dropSystem)
    .expect(state.returned and state.completed and not(state.kept) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantWaitInRuntimeTest = init
    .then(startIn({ ...PLAIN, runner: Pool, home: InTask })).then(hold).then(mutantWaitInRuntime)
    .expect(not(ownerNeverWaitsOnSelf(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusedJobKeepsSystemTest = init
    .then(startIn({ ...PLAIN, home: InTask, threads: Refusing })).then(mutantRefusedJobKeepsSystem)
    .expect(not(noStrandedSystem(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopInsideRuntimeTest = init
    .then(startIn({ ...PLAIN, home: InTask })).then(mutantStopInsideRuntime)
    .expect(not(noCallbackInsideRuntime(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRootFailureCompletesTest = init
    .then(startIn(PLAIN)).then(failRoot).then(mutantRootFailureCompletes)
    .expect(not(rootFailureStaysOpen(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFailedStartKeepsSystemTest = init.then(mutantFailedStartKeepsSystem)
    .expect(not(noStrandedSystem(view(state))) and not(invariant))
}
