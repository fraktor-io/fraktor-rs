// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How the runs of a system hold its end up: the lock of an actor on the calling-thread dispatcher, the way
// of a failure that nobody may catch, and the stop of every actor in a run of its own (#1224, #2179).
//
// One thread of a pool runs the actor `pooled`. A thread of the caller sends from outside. Both tell the
// actors `first` and `second`, which run on the thread that tells them. The thread takes the lock of the
// actor (`ctdLock`) and gives it back when no message of its own is left. If it has the lock already, it
// only queues the message. If the other thread has it, it waits. What another thread runs besides does not
// matter. So a thread that runs one actor runs the next one inside it.
//
// `decideCallingThreadLock` is `CallingThreadLockDecision::decide`, and the five steps of `Fatal` are those of
// `FatalDeliveryState`. Lean proves both (`CallingThreadLock`, `FatalDelivery`).
// The system takes a failure through these steps in one go. So a replay sees what comes of the last one, and
// not the steps between.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:140-161, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:223-246, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:279-338, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-294, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330
// Differences: none.
//
// Left out:
// - Two threads that wait for each other. Pekko's threads go round for ever then.
// - A message that is still queued, or that comes, once the system has been asked to end. Whether the actor
//   has stopped by then depends on the order in which `/user` stops its children.
// - What other threads do while a failure is on its way. `fatal_run_end_impl.qnt` has that.
// - The mailbox of `pooled`, which `mailbox_scheduling_impl.qnt` has, and a suspended actor, which
//   `calling_thread_dispatch_impl.qnt` has.
module parallel_executor_lifecycle_impl {
  import parallel_executor_lifecycle_rules as contract from "../interface/parallel_executor_lifecycle_contract"

  // fraktor-added: a thread of the pool, and the thread of the caller.
  pure val THREADS: Set[str] = Set("pool", "caller")

  // fraktor-added: the actors that run on the thread that tells them.
  pure val CALLED: Set[str] = Set("first", "second")

  // fraktor-added: every actor of the model.
  pure val ACTORS: Set[str] = CALLED.union(Set("pooled"))

  // fraktor-added: bound of the messages that wait for one actor.
  pure val MAX_QUEUED = 2

  // What a thread does that tells an actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:308-337
  type Turn = EnqueueOnly | AcquireAndProcess | WaitAndRetry | Done

  // Where a failure is that nobody may catch.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  type Fatal = NoFailure | Escaped | Handling | ShutdownRequested

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:310-314
  type Wait = NoWait | WaitsFor(str)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364
  type Callback = NotRun | Runs | Returned

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:140-161
  type State = {
    // The actors that each thread runs, the innermost last. The thread has their locks.
    frames: str -> List[str],
    // For which actor each thread waits.
    waits: str -> Wait,
    // How many messages each actor has got from the thread that runs it.
    queued: str -> int,
    // Whether an actor has failed in a way that nobody may catch, and where that failure is.
    failed: bool,
    fatal: Fatal,
    // Whether the system has been asked to end.
    asked: bool,
    // The actors for which `/user` still waits. One that rests has stopped once the system is asked to end.
    living: Set[str],
    // The one termination callback.
    callback: Callback,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody runs, and one termination callback is registered.
  pure val initial: State = {
    frames: THREADS.mapBy(_ => []),
    waits: THREADS.mapBy(_ => NoWait),
    queued: ACTORS.mapBy(_ => 0),
    failed: false,
    fatal: NoFailure,
    asked: false,
    living: ACTORS,
    callback: NotRun,
    seen: contract::registeredOne(contract::initial),
  }

  // `CallingThreadLockDecision::decide`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:308-337
  pure def decideCallingThreadLock(isHeldByCurrent: bool, isFree: bool, hasWork: bool): Turn =
    if (isHeldByCurrent) EnqueueOnly
    else if (not(hasWork)) Done
    else if (isFree) AcquireAndProcess
    else WaitAndRetry

  // `FatalDeliveryState::record_escape`. The failure leaves the run of the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272
  pure def fatalRecordEscape(fatal: Fatal): Fatal = if (fatal == NoFailure) Escaped else fatal

  // `FatalDeliveryState::begin_handling`. The handler of the thread takes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  pure def fatalBeginHandling(fatal: Fatal): Fatal = if (fatal == Escaped) Handling else fatal

  // `FatalDeliveryState::request_shutdown`. The handler calls `terminate`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:894-896
  pure def fatalRequestShutdown(fatal: Fatal): Fatal = if (fatal == Handling) ShutdownRequested else fatal

  // `FatalDeliveryState::begin_shutdown`. `/user` begins to stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  pure def fatalBeginShutdown(fatal: Fatal): Fatal = if (fatal == ShutdownRequested) Handling else fatal

  // `FatalDeliveryState::finish`. The handler returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:894-898
  pure def fatalFinish(fatal: Fatal): Fatal = if (fatal == Handling) NoFailure else fatal

  // fraktor-added: the thread beside `thread`.
  pure def other(thread: str): str = if (thread == "pool") "caller" else "pool"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:310
  pure def runs(s: State, thread: str, actor: str): bool =
    s.frames.get(thread).indices().exists(i => s.frames.get(thread)[i] == actor)

  // fraktor-added: whether any thread runs `actor`.
  pure def isHeld(s: State, actor: str): bool = THREADS.exists(thread => runs(s, thread, actor))

  // `thread` begins to run `actor`, inside what it runs already.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:312-328
  pure def ran(s: State, thread: str, actor: str): State = {
    ...s,
    frames: s.frames.setBy(thread, frames => frames.append(actor)),
    waits: s.waits.set(thread, NoWait),
    seen: contract::entered(s.seen, actor),
  }

  // Once every actor has stopped, `/user` stops, and the system calls its callback.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def endedIfStopped(s: State): State =
    if (s.living != Set() or s.callback != NotRun) s
    else { ...s, callback: Runs, seen: contract::callbackBegan(s.seen, 1) }

  // `/user` stops its children. One that rests stops at once, and the others when their run is over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
  pure def stopped(s: State): State =
    endedIfStopped({ ...s, asked: true, living: s.living.filter(actor => isHeld(s, actor)) })

  // `thread` gives the lock of the innermost actor back, and a thread that waits for it takes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:312-333
  pure def gaveBack(s: State, thread: str): State = {
    val frames = s.frames.get(thread)
    val actor = frames[frames.length() - 1]
    val freed = {
      ...s,
      frames: s.frames.set(thread, frames.slice(0, frames.length() - 1)),
      living: if (s.asked) s.living.exclude(Set(actor)) else s.living,
      seen: contract::left(s.seen, actor),
    }
    val isWaitedFor = s.waits.get(other(thread)) == WaitsFor(actor)
    val turn = decideCallingThreadLock(runs(freed, other(thread), actor), not(isHeld(freed, actor)), isWaitedFor)
    if (turn == AcquireAndProcess) ran(freed, other(thread), actor) else endedIfStopped(freed)
  }

  // Whether nothing is queued and nobody waits.
  // fraktor-added: what the model asks for before the system is asked to end.
  pure def isClear(s: State): bool = and {
    ACTORS.forall(actor => s.queued.get(actor) == 0),
    THREADS.forall(thread => s.waits.get(thread) == NoWait),
  }

  // fraktor-added: whether `thread` runs an actor and does not wait.
  pure def mayFinish(s: State, thread: str): bool =
    s.waits.get(thread) == NoWait and s.frames.get(thread) != []

  // Whether `thread` is in a place from which it can tell somebody something.
  // fraktor-added: the pool does nothing by itself but to run `pooled`.
  pure def mayTell(s: State, thread: str): bool = and {
    not(s.asked),
    s.waits.get(thread) == NoWait,
    thread == "pool" implies s.frames.get(thread) != [],
  }

  // fraktor-added: nobody runs, and one termination callback is registered.
  action init: bool = state' = initial

  // The pool runs `pooled`, which has got a message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  action beginPooled: bool = all {
    not(state.asked),
    state.frames.get("pool") == [],
    state' = ran(state, "pool", "pooled"),
  }

  // `thread` tells `actor` something, and `turn` says what it does then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:232-246
  action tellBy(thread: str, actor: str, turn: Turn): bool = all {
    mayTell(state, thread),
    match turn {
      | EnqueueOnly => all {
          state.queued.get(actor) < MAX_QUEUED,
          state' = { ...state, queued: state.queued.setBy(actor, queued => queued + 1) },
        }
      | AcquireAndProcess => state' = ran(state, thread, actor)
      | WaitAndRetry => all {
          state.waits.get(other(thread)) == NoWait,
          state' = { ...state, waits: state.waits.set(thread, WaitsFor(actor)) },
        }
      | Done => state' = state
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:232-246
  action tell(thread: str, actor: str): bool =
    tellBy(thread, actor, decideCallingThreadLock(runs(state, thread, actor), not(isHeld(state, actor)), true))

  // The innermost actor of `thread` returns from `receive`, and gets the next message if it has one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:279-306
  action finish(thread: str): bool = all {
    mayFinish(state, thread),
    val actor = state.frames.get(thread)[state.frames.get(thread).length() - 1]
    if (state.queued.get(actor) > 0)
      state' = {
        ...state,
        queued: state.queued.setBy(actor, queued => queued - 1),
        seen: contract::entered(contract::left(state.seen, actor), actor),
      }
    else state' = gaveBack(state, thread),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  action terminate: bool = all {
    not(state.asked),
    isClear(state),
    state' = stopped(state),
  }

  // `pooled` fails, and nobody may catch it. The run gives the mailbox back first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272
  action failFatally: bool = all {
    state.frames.get("pool") == ["pooled"],
    isClear(state),
    state' = { ...gaveBack(state, "pool"), failed: true, fatal: fatalRecordEscape(state.fatal) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  action handleFatal: bool = all {
    state.fatal == Escaped,
    state' = { ...state, fatal: fatalBeginHandling(state.fatal) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:894-896
  action askForFatal: bool = all {
    state.fatal == Handling,
    not(state.asked),
    state' = { ...state, fatal: fatalRequestShutdown(state.fatal) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  action stopForFatal: bool = all {
    state.fatal == ShutdownRequested,
    state' = { ...stopped(state), fatal: fatalBeginShutdown(state.fatal) },
  }

  // The system has been asked to end, by the handler or before it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:894-898
  action finishFatal: bool = all {
    state.fatal == Handling,
    state.asked,
    state' = { ...state, fatal: fatalFinish(state.fatal) },
  }

  // The termination callback returns, and the system completes its end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364
  action returnCallback: bool = all {
    state.callback == Runs,
    state' = { ...state, callback: Returned, seen: contract::completed(contract::callbackReturned(state.seen)) },
  }

  // The system has ended, and nothing happens any more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364
  action rest: bool = all {
    state.callback == Returned,
    state' = state,
  }

  // fraktor-added: the steps of the handler of a failure. No other thread moves between them.
  action handlerStep: bool = any { handleFatal, askForFatal, stopForFatal, finishFatal }

  // fraktor-added: what threads do to each other before the system is asked to end.
  action threadStep: bool = any {
    beginPooled,
    {
      nondet thread = THREADS.filter(thread => mayFinish(state, thread) or mayTell(state, thread)).oneOf()
      nondet actor = CALLED.oneOf()
      any { tell(thread, actor), finish(thread) }
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    handlerStep,
    all { state.fatal == NoFailure, any { threadStep, terminate, failFatally, returnCallback, rest } },
  }

  // fraktor-added: negative control, a thread that runs an actor again inside its own run.
  action mutantReentryRuns(thread: str, actor: str): bool = all {
    runs(state, thread, actor),
    tellBy(thread, actor, AcquireAndProcess),
  }

  // fraktor-added: next-state relation with `mutantReentryRuns`.
  action mutantReentryRunsStep: bool = {
    nondet threadOfMutant = THREADS.oneOf()
    nondet actorOfMutant = CALLED.oneOf()
    any { threadStep, mutantReentryRuns(threadOfMutant, actorOfMutant) }
  }

  // fraktor-added: negative control, a thread that runs an actor beside the thread that has its lock. The
  // other thread does not wait, because two threads would wait for each other otherwise.
  action mutantLockIsIgnored(thread: str, actor: str): bool = all {
    runs(state, other(thread), actor),
    state.waits.get(other(thread)) == NoWait,
    tellBy(thread, actor, AcquireAndProcess),
  }

  // fraktor-added: next-state relation with `mutantLockIsIgnored`.
  action mutantLockIsIgnoredStep: bool = {
    nondet threadOfMutant = THREADS.oneOf()
    nondet actorOfMutant = CALLED.oneOf()
    any { threadStep, mutantLockIsIgnored(threadOfMutant, actorOfMutant) }
  }

  // fraktor-added: negative control, a thread that only queues a message while any other actor runs (#1831).
  action mutantUnrelatedRunDefers(thread: str, actor: str): bool = all {
    not(isHeld(state, actor)),
    state.seen.inside != Set(),
    tellBy(thread, actor, EnqueueOnly),
  }

  // fraktor-added: next-state relation with `mutantUnrelatedRunDefers`.
  action mutantUnrelatedRunDefersStep: bool = {
    nondet threadOfMutant = THREADS.oneOf()
    nondet actorOfMutant = CALLED.oneOf()
    any { threadStep, mutantUnrelatedRunDefers(threadOfMutant, actorOfMutant) }
  }

  // fraktor-added: negative control, a lock whose return wakes nobody.
  action mutantWaiterSleepsOn(thread: str): bool = all {
    state.frames.get(thread) != [],
    val actor = state.frames.get(thread)[state.frames.get(thread).length() - 1]
    all {
      state.waits.get(other(thread)) == WaitsFor(actor),
      state.queued.get(actor) == 0,
      state' = {
        ...gaveBack({ ...state, waits: state.waits.set(other(thread), NoWait) }, thread),
        waits: state.waits,
      },
    },
  }

  // fraktor-added: next-state relation with `mutantWaiterSleepsOn`.
  action mutantWaiterSleepsOnStep: bool = {
    nondet threadOfMutant = THREADS.oneOf()
    any { threadStep, mutantWaiterSleepsOn(threadOfMutant) }
  }

  // fraktor-added: negative control, a system whose end does not wait for the run of a thread.
  action mutantEndForgetsRun: bool = all {
    not(state.asked),
    state.fatal == NoFailure,
    isClear(state),
    state.seen.inside != Set(),
    state' = endedIfStopped({ ...state, asked: true, living: Set() }),
  }

  // fraktor-added: next-state relation with `mutantEndForgetsRun`.
  action mutantEndForgetsRunStep: bool = any { step, mutantEndForgetsRun }

  // fraktor-added: negative control, a handler that returns without a call of `terminate`. Nobody runs, so
  // that the system would end at once.
  action mutantHandlerForgetsEnd: bool = all {
    state.fatal == Handling,
    not(state.asked),
    state.seen.inside == Set(),
    state' = { ...state, fatal: fatalFinish(state.fatal) },
  }

  // fraktor-added: next-state relation with `mutantHandlerForgetsEnd`.
  action mutantHandlerForgetsEndStep: bool = any { step, mutantHandlerForgetsEnd }

  // No two threads run one actor, and no thread runs it inside itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:308-314
  val eachActorHasOneRun: bool = and {
    ACTORS.forall(actor => not(runs(state, "pool", actor) and runs(state, "caller", actor))),
    THREADS.forall(thread => {
      val frames = state.frames.get(thread)
      frames.indices().forall(i => frames.indices().forall(j => frames[i] == frames[j] implies i == j))
    }),
    state.seen.inside == ACTORS.filter(actor => isHeld(state, actor)),
  }

  // A thread waits only while the other one has the lock, so somebody wakes it. The other one does not wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:310-333
  val whoeverWaitsIsWoken: bool = THREADS.forall(thread =>
    match state.waits.get(thread) {
      | NoWait => true
      | WaitsFor(actor) => runs(state, other(thread), actor) and state.waits.get(other(thread)) == NoWait
    }
  )

  // A message waits only for an actor that runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:140-151
  val nothingWaitsForARestingActor: bool =
    ACTORS.forall(actor => state.queued.get(actor) > 0 implies isHeld(state, actor))

  // An actor that runs has not stopped, and the callback comes after the last of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
  val endWaitsForRuns: bool = and {
    state.seen.inside.subseteq(state.living),
    state.callback != NotRun implies state.asked and state.living == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  val everyFailureEndsTheSystem: bool = state.failed and state.fatal == NoFailure implies state.asked

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    eachActorHasOneRun,
    whoeverWaitsIsWoken,
    nothingWaitsForARestingActor,
    endWaitsForRuns,
    everyFailureEndsTheSystem,
  }

  // #1831: the caller runs `first` while the pool runs `pooled`, which runs `second` inside itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:140-161
  run threadsRunActorsBesideEachOtherTest = init
    .then(beginPooled)
    .then(tell("caller", "first"))
    .then(tell("pool", "second"))
    .expect(state.frames.get("pool") == ["pooled", "second"] and state.frames.get("caller") == ["first"] and invariant)
    .then(finish("pool")).expect(state.frames.get("pool") == ["pooled"] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:308-311
  run reentryOnlyQueuesTest = init
    .then(tell("caller", "first"))
    .then(tell("caller", "first")).expect(state.frames.get("caller") == ["first"] and invariant)
    .then(finish("caller")).expect(state.frames.get("caller") == ["first"] and invariant)
    .then(finish("caller")).expect(state.frames.get("caller") == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:312-333
  run otherThreadWaitsForTheLockTest = init
    .then(beginPooled)
    .then(tell("pool", "first"))
    .then(tell("caller", "first")).expect(state.waits.get("caller") == WaitsFor("first") and invariant)
    .then(finish("pool")).expect(state.frames.get("caller") == ["first"] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212
  run endWaitsForEveryRunTest = init
    .then(beginPooled)
    .then(tell("caller", "first"))
    .then(terminate).expect(state.living == Set("pooled", "first") and invariant)
    .then(finish("pool")).expect(state.callback == NotRun and invariant)
    .then(finish("caller")).expect(state.callback == Runs and invariant)
    .then(returnCallback).expect(state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  run failureEndsTheSystemTest = init
    .then(beginPooled)
    .then(tell("caller", "first"))
    .then(failFatally).expect(state.fatal == Escaped and not(state.asked) and invariant)
    .then(handleFatal)
    .then(askForFatal)
    .then(stopForFatal).expect(state.fatal == Handling and state.living == Set("first") and invariant)
    .then(finishFatal).expect(state.fatal == NoFailure and state.callback == NotRun and invariant)
    .then(finish("caller")).expect(state.callback == Runs and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  run failureOfASystemThatEndsTest = init
    .then(beginPooled)
    .then(terminate)
    .then(failFatally).expect(state.fatal == Escaped and state.callback == Runs and invariant)
    .then(handleFatal)
    .then(finishFatal).expect(state.fatal == NoFailure and invariant)

  // `CallingThreadLockDecision::decide` on every input.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:308-337
  run lockDecisionTest = init.expect(Set(true, false).forall(isFree => Set(true, false).forall(hasWork => and {
    decideCallingThreadLock(true, isFree, hasWork) == EnqueueOnly,
    decideCallingThreadLock(false, isFree, false) == Done,
    decideCallingThreadLock(false, true, true) == AcquireAndProcess,
    decideCallingThreadLock(false, false, true) == WaitAndRetry,
  })))

  // A failure goes through each stage once, and a second one that comes meanwhile changes nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
  run failureStagesTest = {
    val handled = fatalBeginHandling(fatalRecordEscape(NoFailure))
    val shutDown = fatalBeginShutdown(fatalRequestShutdown(handled))
    init.expect(and {
      handled == Handling,
      fatalRequestShutdown(handled) == ShutdownRequested,
      shutDown == Handling,
      fatalFinish(shutDown) == NoFailure,
      Set(Escaped, Handling, ShutdownRequested).forall(fatal => fatalRecordEscape(fatal) == fatal),
    })
  }

  // fraktor-added: each negative control breaks the rule that it is about.
  run mutantsBreakTheirRulesTest = init
    .then(tell("caller", "first"))
    .then(mutantReentryRuns("caller", "first"))
    .expect(not(eachActorHasOneRun) and not(contract::contractHolds(state.seen)))
    .then(init)
    .then(beginPooled)
    .then(tell("pool", "first"))
    .then(mutantLockIsIgnored("caller", "first"))
    .expect(not(eachActorHasOneRun) and not(contract::contractHolds(state.seen)))
    .then(init)
    .then(beginPooled)
    .then(mutantUnrelatedRunDefers("caller", "first")).expect(not(nothingWaitsForARestingActor))
    .then(init)
    .then(beginPooled)
    .then(tell("pool", "first"))
    .then(tell("caller", "first"))
    .then(mutantWaiterSleepsOn("pool")).expect(not(whoeverWaitsIsWoken))
    .then(init)
    .then(tell("caller", "first"))
    .then(mutantEndForgetsRun).expect(not(endWaitsForRuns) and not(contract::contractHolds(state.seen)))
    .then(init)
    .then(beginPooled)
    .then(failFatally)
    .then(handleFatal)
    .then(mutantHandlerForgetsEnd).expect(not(everyFailureEndsTheSystem))
}
