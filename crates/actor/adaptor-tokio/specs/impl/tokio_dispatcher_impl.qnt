// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How the workers of the executor on Tokio rest and wake
// (crates/actor/adaptor-tokio/src/dispatcher/).
//
// Each worker is a long-lived Tokio task. An action is one step of
// `Worker::step`, or one call of the queue that the workers share. Between the
// look that finds the queue empty (`look`) and the rest (`settle`) other threads
// can submit, so `settle` looks once more.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a worker that was rung and has not looked yet
//       (`Rung`), and one that yields (`Yielding`).
//   (2) Drop before completion : `endRuntime` drops the workers with their futures.
//   (3) re-entry : `submitInside`, a task that submits to its own executor.
//
// Tokio puts a task that is woken inside another one into a slot of the calling
// thread, from which no other thread takes it. `InSlot` is a worker that waits
// there for a task that may never end. Only a broken executor has one.
//
// A thread of Tokio may fall asleep without a look at the queues, because it
// counts on another one that is awake. When that one blocks in a task, a worker
// that it has taken along is `Stranded` (#3321): it can run, but no thread that
// is awake looks for it. Tokio does this and the executor cannot prevent it. So
// a lookout, a thread outside the runtime, wakes the runtime while a task waits.
// It dozes while the queue is empty.
//
// The proof is by induction: `init` offers every state that keeps `invariant`, and one
// step from there keeps it (`quint-verify/tokio_dispatcher_impl.json`). A replay walks
// from `start`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:60-72
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:480-495
// Differences: a runtime that ends before the system takes the workers with it. The tasks that wait are then dropped.
module tokio_dispatcher_impl {
  import tokio_dispatcher_rules as contract from "../boundary/tokio_dispatcher_boundary"

  // fraktor-added: two workers show a ring that is lost beside a busy one.
  pure val WORKERS = Set(1, 2)

  // fraktor-added: bound of the submissions in one run of the model.
  pure val MAX_TASKS = 6

  // fraktor-added: the setting `runs_per_yield` in the replay.
  pure val RUNS_PER_YIELD = 2

  // fraktor-added: what a worker does next, or waits for.
  type Phase = Looking | Idle | Resting | Rung | InSlot | Running | Yielding | Stranded | Left

  // `counted` says whether the queue still counts the last run of the worker.
  // fraktor-added: the state of one worker.
  type Worker = { phase: Phase, runs: int, counted: bool }

  // `first` is the worker that rests longest, which is the next one to be rung.
  // fraktor-added: the workers, their queue, whether the lookout is awake, and the contract state that they keep.
  type State = {
    workers: int -> Worker,
    first: int,
    waiting: int,
    closed: bool,
    watched: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: both workers have started and look for a task.
  pure val initial: State = {
    workers: WORKERS.mapBy(w => { phase: Looking, runs: 0, counted: false }),
    first: 1,
    waiting: 0,
    closed: false,
    watched: false,
    seen: contract::initial,
  }

  // fraktor-added: reads the phase of a worker.
  pure def phaseOf(s: State, w: int): Phase = s.workers.get(w).phase

  // fraktor-added: counts the workers in one of `phases`.
  pure def count(s: State, phases: Set[Phase]): int = WORKERS.filter(w => phases.contains(phaseOf(s, w))).size()

  // fraktor-added: the workers that need somebody to wake them.
  pure def asleepIn(s: State): int = count(s, if (s.watched) Set(Resting, InSlot) else Set(Resting, InSlot, Stranded))

  // fraktor-added: the workers that look at the queue without that.
  pure def comingIn(s: State): int =
    count(s, if (s.watched) Set(Looking, Idle, Rung, Yielding, Stranded) else Set(Looking, Idle, Rung, Yielding))

  // fraktor-added: moves one worker on.
  pure def moved(s: State, w: int, phase: Phase): State =
    { ...s, workers: s.workers.setBy(w, me => { ...me, phase: phase }) }

  // fraktor-added: wakes the worker that rests longest, which gets to `phase`.
  pure def rung(s: State, phase: Phase): State =
    if (phaseOf(s, s.first) == Resting) moved(s, s.first, phase)
    else if (phaseOf(s, 3 - s.first) == Resting) moved(s, 3 - s.first, phase)
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  pure def pushed(s: State, phase: Phase): State =
    if (s.closed) { ...s, seen: contract::refuse(s.seen, true) }
    else rung({ ...s, waiting: s.waiting + 1, watched: true, seen: contract::take(s.seen, false) }, phase)

  // fraktor-added: the worker takes a task, leaves a closed queue, or goes on to rest.
  pure def looked(s: State, w: int): State = {
    val me = s.workers.get(w)
    if (s.waiting > 0)
      { ...s, waiting: s.waiting - 1, seen: contract::start(s.seen),
        workers: s.workers.set(w, { phase: Running, runs: me.runs + 1, counted: true }) }
    else
      { ...s, workers: s.workers.set(w, { ...me, phase: if (s.closed) Left else Idle, counted: false }) }
  }

  // fraktor-added: the worker rests, behind another one that already does.
  pure def rested(s: State, w: int): State =
    { ...moved(s, w, Resting), first: if (phaseOf(s, 3 - w) == Resting) 3 - w else w }

  // fraktor-added: a worker yields after a fixed number of runs.
  pure def ended(s: State, w: int): State =
    if (s.workers.get(w).runs < RUNS_PER_YIELD) moved(s, w, Looking)
    else { ...s, workers: s.workers.set(w, { ...s.workers.get(w), phase: Yielding, runs: 0 }) }

  // What the promises of the executor rest on, so that every step keeps them. It says nothing of `counted`,
  // which no promise reads.
  // fraktor-added: the part of `invariant` that makes it inductive.
  pure def inductive(s: State): bool = and {
    s.workers.keys() == WORKERS,
    WORKERS.contains(s.first),
    s.waiting >= 0,
    s.seen.started >= 0,
    s.seen.dropped >= 0,
    s.seen.refused >= 0,
    s.seen.taken + s.seen.refused <= MAX_TASKS,
    // Only a broken executor leaves a worker in a slot.
    count(s, Set(InSlot)) == 0,
    // A worker that has run its number of tasks yields before it does anything else.
    WORKERS.forall(w => {
      val me = s.workers.get(w)
      me.runs >= 0 and me.runs <= (if (me.phase == Running) RUNS_PER_YIELD else RUNS_PER_YIELD - 1)
    }),
    // A worker leaves only an empty queue that takes nothing more.
    count(s, Set(Left)) > 0 implies (s.closed and s.waiting == 0),
    s.closed implies count(s, Set(Resting)) == 0,
    s.waiting > 0 implies s.watched,
  }

  // fraktor-added: the executor starts.
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant, reachable or not. The counts must be in range before the other
  // choices: the simulator tries every value of a finite set until the rest holds, but an integer once. So a simulation
  // gives this up and walks from `start`.
  action anywhere: bool = {
    nondet waiting = Int.oneOf()
    nondet started = Int.oneOf()
    nondet dropped = Int.oneOf()
    nondet refused = Int.oneOf()
    all {
      Set(waiting, started, dropped, refused).forall(tasks => tasks >= 0 and tasks <= MAX_TASKS),
      {
        nondet phase1 = Set(Looking, Idle, Resting, Rung, InSlot, Running, Yielding, Stranded, Left).oneOf()
        nondet phase2 = Set(Looking, Idle, Resting, Rung, InSlot, Running, Yielding, Stranded, Left).oneOf()
        nondet runs1 = 0.to(RUNS_PER_YIELD).oneOf()
        nondet runs2 = 0.to(RUNS_PER_YIELD).oneOf()
        nondet counted1 = Set(false, true).oneOf()
        nondet counted2 = Set(false, true).oneOf()
        nondet longest = WORKERS.oneOf()
        nondet closed = Set(false, true).oneOf()
        nondet watched = Set(false, true).oneOf()
        val s = {
          workers: WORKERS.mapBy(w =>
            if (w == 1) { phase: phase1, runs: runs1, counted: counted1 }
            else { phase: phase2, runs: runs2, counted: counted2 }),
          first: longest,
          waiting: waiting,
          closed: closed,
          watched: watched,
          seen: {
            taken: started + dropped + waiting,
            refused: refused,
            started: started,
            dropped: dropped,
            takenAfterClose: false,
            refusedWhileOpen: false,
            droppedBesideWorker: false,
          },
        }
        all {
          contract::contractHolds(s.seen, s.waiting, asleepIn(s), comingIn(s)),
          inductive(s),
          state' = s,
        }
      },
    }
  }

  // fraktor-added: the states that the induction starts from. A simulation walks from `start`.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  action submit: bool = all {
    state.seen.taken + state.seen.refused < MAX_TASKS,
    state' = pushed(state, Rung),
  }

  // fraktor-added: the task of `w` submits to its own executor, and goes on.
  action submitInside(w: int): bool = all {
    phaseOf(state, w) == Running,
    state.seen.taken + state.seen.refused < MAX_TASKS,
    state' = pushed(state, Rung),
  }

  // fraktor-added: the worker asks the queue for a task.
  action look(w: int): bool = all {
    phaseOf(state, w) == Looking,
    state' = looked(state, w),
  }

  // fraktor-added: the worker looks once more, and rests if nothing has come.
  action settle(w: int): bool = all {
    phaseOf(state, w) == Idle,
    state' = if (state.waiting > 0 or state.closed) moved(state, w, Looking) else rested(state, w),
  }

  // fraktor-added: a thread of the runtime takes up a worker that was rung.
  action wake(w: int): bool = all {
    phaseOf(state, w) == Rung,
    state' = moved(state, w, Looking),
  }

  // fraktor-added: the task of `w` ends.
  action finish(w: int): bool = all {
    phaseOf(state, w) == Running,
    state' = ended(state, w),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:480-495
  action panicIn(w: int): bool = all {
    phaseOf(state, w) == Running,
    state' = ended(state, w),
  }

  // fraktor-added: the other tasks of the runtime have had their turn.
  action goOn(w: int): bool = all {
    phaseOf(state, w) == Yielding,
    state' = moved(state, w, Looking),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-139
  action close: bool = all {
    not(state.closed),
    state' = {
      ...state,
      closed: true,
      workers: state.workers.keys().mapBy(w =>
        if (phaseOf(state, w) == Resting) { ...state.workers.get(w), phase: Rung } else state.workers.get(w)),
    },
  }

  // fraktor-added: the runtime ends before the system, and drops the workers.
  action endRuntime: bool = all {
    count(state, Set(Running)) == 0,
    count(state, Set(Left)) < 2,
    state' = {
      ...state,
      waiting: 0,
      closed: true,
      workers: state.workers.keys().mapBy(w => { ...state.workers.get(w), phase: Left }),
      seen: contract::abandon(state.seen, state.waiting, 0),
    },
  }

  // fraktor-added: the thread that has taken `w` along blocks in a task, and the other one falls asleep.
  action strand(w: int): bool = all {
    Set(Looking, Rung).contains(phaseOf(state, w)),
    phaseOf(state, 3 - w) == Running,
    state' = moved(state, w, Stranded),
  }

  // fraktor-added: the lookout wakes a thread, or the one that `w` waits for is free again.
  action rescue(w: int): bool = all {
    phaseOf(state, w) == Stranded,
    (state.watched and state.waiting > 0) or phaseOf(state, 3 - w) != Running,
    state' = moved(state, w, Looking),
  }

  // fraktor-added: the lookout finds the queue empty.
  action doze: bool = all {
    state.watched,
    state.waiting == 0,
    state' = { ...state, watched: false },
  }

  // One thread takes both workers from the queue of the runtime and blocks in the
  // first, and the other thread falls asleep. This is how the executor starts in #3321.
  // fraktor-added: `look(1)` and `strand(2)` in one step.
  action fallAsleep: bool = all {
    state.seen.started == 0,
    WORKERS.forall(w => phaseOf(state, w) == Looking),
    state.waiting > 0,
    state' = moved(looked(state, 1), 2, Stranded),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet other = WORKERS.oneOf()
    any { ledStep, strand(other), rescue(other), doze, fallAsleep }
  }

  // fraktor-added: next-state relation of threads that Tokio wakes in time.
  action ledStep: bool = {
    nondet w = WORKERS.oneOf()
    any { submit, submitInside(w), look(w), settle(w), wake(w), finish(w), panicIn(w), goOn(w), close, endRuntime }
  }

  // fraktor-added: next-state relation without an end, so that walks get to more hand-overs.
  action openStep: bool = {
    nondet w = WORKERS.oneOf()
    any { submit, submitInside(w), look(w), settle(w), wake(w), finish(w), goOn(w) }
  }

  // Until a thread takes the workers, only submissions come.
  // fraktor-added: next-state relation of a runtime whose threads fall asleep as the executor starts.
  action sleeperStep: bool = {
    nondet w = WORKERS.oneOf()
    any {
      submit,
      fallAsleep,
      all { state.seen.started > 0, any { submitInside(w), look(w), settle(w), wake(w), finish(w), goOn(w), rescue(w), doze } },
    }
  }

  // fraktor-added: negative control, a submission that does not wake the lookout for a stranded worker (#3321).
  action mutantSubmitUnwatched: bool = all {
    count(state, Set(Stranded)) > 0,
    not(state.watched),
    count(state, Set(Running)) > 0,
    state' = { ...state, waiting: state.waiting + 1, seen: contract::take(state.seen, false) },
  }

  // fraktor-added: negative control, a worker that rests without its second look.
  action mutantSettleBlindly(w: int): bool = all {
    phaseOf(state, w) == Idle,
    state.waiting > 0,
    state' = rested(state, w),
  }

  // fraktor-added: negative control, a ring that leaves the worker in the slot of a busy thread.
  action mutantRingIntoSlot(w: int): bool = all {
    phaseOf(state, w) == Running,
    count(state, Set(Resting)) > 0,
    state' = pushed(state, InSlot),
  }

  // fraktor-added: negative control, a submission that rings nobody.
  action mutantSubmitSilently: bool = all {
    count(state, Set(Resting)) > 0,
    state' = { ...state, waiting: state.waiting + 1, seen: contract::take(state.seen, false) },
  }

  // fraktor-added: negative control, a closed queue that takes a task.
  action mutantTakeAfterClose: bool = all {
    state.closed,
    count(state, Set(Left)) < 2,
    state' = { ...state, waiting: state.waiting + 1, seen: contract::take(state.seen, true) },
  }

  // fraktor-added: negative control, a worker that never yields.
  action mutantFinishWithoutYield(w: int): bool = all {
    phaseOf(state, w) == Running,
    state.workers.get(w).runs == RUNS_PER_YIELD,
    state' = moved(state, w, Looking),
  }

  // fraktor-added: walks that may rest without the second look.
  action settleBlindlyStep: bool = {
    nondet broken = WORKERS.oneOf()
    any { openStep, mutantSettleBlindly(broken) }
  }

  // fraktor-added: walks that may leave a rung worker in a slot.
  action ringIntoSlotStep: bool = {
    nondet broken = WORKERS.oneOf()
    any { openStep, mutantRingIntoSlot(broken) }
  }

  // fraktor-added: walks that may submit without a ring.
  action submitSilentlyStep: bool = any { openStep, mutantSubmitSilently }

  // fraktor-added: walks that may leave a stranded worker to itself.
  action submitUnwatchedStep: bool = any { sleeperStep, mutantSubmitUnwatched }

  // fraktor-added: walks that may take a task after the end.
  action takeAfterCloseStep: bool = any { ledStep, mutantTakeAfterClose }

  // fraktor-added: walks that may skip a yield.
  action finishWithoutYieldStep: bool = {
    nondet broken = WORKERS.oneOf()
    any { openStep, mutantFinishWithoutYield(broken) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345
  val contractKept: bool = contract::contractHolds(state.seen, state.waiting, asleepIn(state), comingIn(state))

  // fraktor-added: no task waits for a worker that is gone.
  val waitingHasWorker: bool = state.waiting > 0 implies count(state, Set(Left)) < 2

  // fraktor-added: the other tasks of the runtime wait for a bounded number of runs.
  val yieldsInTime: bool = WORKERS.forall(w => state.workers.get(w).runs <= RUNS_PER_YIELD)

  // fraktor-added: nobody sleeps through the end.
  val closedWakesAll: bool = state.closed implies count(state, Set(Resting)) == 0

  // fraktor-added: the lookout is awake while a task waits.
  val waitingIsWatched: bool = state.waiting > 0 implies state.watched

  // fraktor-added: everything that `quint verify` checks.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.waiting, asleepIn(state), comingIn(state)),
    waitingHasWorker,
    yieldsInTime,
    closedWakesAll,
    waitingIsWatched,
    inductive(state),
  }

  // fraktor-added: the start is one of the states that the induction covers.
  run startIsCoveredTest = start.expect(invariant)

  // fraktor-added: a task that arrives between the look and the rest.
  run submitBetweenLooksTest = start
    .then(look(1)).then(submit).then(settle(1))
    .expect(phaseOf(state, 1) == Looking and invariant)

  // fraktor-added: one task rings one worker, and two tasks ring both.
  run eachTaskRingsOneWorkerTest = start
    .then(look(1)).then(settle(1)).then(look(2)).then(settle(2))
    .then(submit).expect(phaseOf(state, 1) == Rung and phaseOf(state, 2) == Resting and invariant)
    .then(submit).expect(phaseOf(state, 2) == Rung and invariant)

  // fraktor-added: a task that waits for the one it submits gets it run by the other worker.
  run submitInsideWakesPeerTest = start
    .then(submit).then(look(1)).then(look(2)).then(settle(2))
    .then(submitInside(1)).then(wake(2)).then(look(2))
    .expect(count(state, Set(Running)) == 2 and state.waiting == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-139
  run closedExecutorRunsWhatItTookTest = start
    .then(submit).then(close).then(submit).then(look(1))
    .expect(state.seen.refused == 1 and phaseOf(state, 1) == Running and invariant)
    .then(finish(1)).then(look(1)).then(look(2))
    .expect(count(state, Set(Left)) == 2 and invariant)

  // fraktor-added: the workers go with their runtime, and so do the tasks that wait.
  run endOfRuntimeDropsTasksTest = start
    .then(submit).then(submit).then(endRuntime)
    .expect(state.seen.dropped == 2 and invariant)
    .then(submit).expect(state.seen.refused == 1 and invariant)

  // fraktor-added: a yield comes after the runs of the setting.
  run yieldAfterRunsTest = start
    .then(submit).then(submit).then(look(1)).then(finish(1)).then(look(1)).then(panicIn(1))
    .expect(phaseOf(state, 1) == Yielding and invariant)

  // fraktor-added: the lookout gets the second worker to a thread (#3321).
  run lookoutRescuesStrandedWorkerTest = start
    .then(submit).then(submit).then(fallAsleep)
    .expect(phaseOf(state, 2) == Stranded and state.waiting == 1 and invariant)
    .then(rescue(2)).then(look(2))
    .expect(count(state, Set(Running)) == 2 and state.waiting == 0 and invariant)

  // fraktor-added: a task that comes while the lookout dozes wakes it.
  run submitWakesLookoutTest = start
    .then(submit).then(fallAsleep).then(doze)
    .expect(not(state.watched) and invariant)
    .then(submit).expect(state.watched and invariant)
    .then(rescue(2)).then(look(2)).expect(count(state, Set(Running)) == 2 and invariant)

  // fraktor-added: nobody comes for the task beside a stranded worker.
  run mutantSubmitUnwatchedTest = start
    .then(submit).then(fallAsleep).then(doze).then(mutantSubmitUnwatched)
    .expect(not(contractKept) and not(waitingIsWatched))

  // fraktor-added: the worker rests beside a task.
  run mutantSettleBlindlyTest = start
    .then(look(1)).then(submit).then(look(2)).then(submit).then(mutantSettleBlindly(1))
    .expect(not(contractKept))

  // fraktor-added: the peer cannot get to the task.
  run mutantRingIntoSlotTest = start
    .then(submit).then(look(1)).then(look(2)).then(settle(2)).then(mutantRingIntoSlot(1))
    .expect(not(contractKept))

  // fraktor-added: nobody comes for the task.
  run mutantSubmitSilentlyTest = start
    .then(look(1)).then(settle(1)).then(look(2)).then(settle(2)).then(mutantSubmitSilently)
    .expect(not(contractKept))

  // fraktor-added: the task is taken too late.
  run mutantTakeAfterCloseTest = start.then(close).then(mutantTakeAfterClose).expect(not(contractKept))

  // fraktor-added: the worker is past its number of runs.
  run mutantFinishWithoutYieldTest = start
    .then(submit).then(submit).then(submit)
    .then(look(1)).then(finish(1)).then(look(1)).then(mutantFinishWithoutYield(1)).then(look(1))
    .expect(not(yieldsInTime))
}
