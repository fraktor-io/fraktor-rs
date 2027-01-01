// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Who runs the tasks of the executor on Tokio when it is shut down, when its runtime
// ends before it, and when a task ends the thread of a pinned executor
// (crates/actor/adaptor-tokio/src/dispatcher/, #3601, #4056).
//
// The workers are tasks of the runtime, or threads that have entered it. Workers that
// are tasks belong here to a runtime that has not polled them yet, so none of them
// runs anything. tokio_dispatcher_impl.qnt has the others. Threads run their tasks at
// the same time, also on a runtime with one worker.
//
// The end of the runtime drops the workers that are tasks, and tells the threads to
// leave together once no task runs. The last worker to leave asks for one thread that
// does not depend on the runtime (`RunQueue::leave`). When the system does not start
// it, the queue closes and its tasks are dropped.
//
// A pinned executor has one thread, which does not depend on the runtime. A task that
// panics ends it. It gives its worker to a new thread first, and then the system hears
// of the panic (`ThreadStarter::run_pinned`). When the system does not start that
// thread, the old one reports and goes on with its worker.
//
// Each action is something that happens to the executor, and `rested` is what its
// workers do about it until they all wait. Bind each intermediate state so that
// Apalache does not inline the preceding updates at every field read.
//
// `contractKept` and `kept` together are inductive: a step from any state that satisfies both ends in
// one that does. So `step` asserts them for the state it starts from, and the solver need not derive
// them from the history.
// That hides nothing, because `invariant` is checked at init and after every step.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a task that still runs while the threads retire
//       (`Retiring` with `running > 0`), and a report that has not ended (`reporting > 0`).
//   (2) Drop before completion : `endRuntime` drops futures that were never polled.
//   (3) re-entry : a report that submits to its own executor is a `submit` with
//       `reporting > 0`. Also a task that is dropped submits again and is refused. The unit test
//       `without_another_thread_the_end_of_the_runtime_drops_what_waits_and_refuses_the_rest`
//       has that, because the model counts tasks and does not see them drop.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-171, actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:28-42, actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:235-261, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:872-882, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-624, actor/src/main/resources/reference.conf:388-400, actor/src/main/resources/reference.conf:476-486
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
// Differences: a runtime that ends before the system takes its workers with it. One thread takes their place, and the tasks that wait are dropped only when the system starts no thread.
module tokio_dispatcher_end_impl {
  import tokio_dispatcher_rules as contract from "../boundary/tokio_dispatcher_boundary"

  // fraktor-added: two workers show that only the last one asks for the thread.
  pure val WORKERS = 2

  // fraktor-added: bound of the submissions in one run of the model.
  pure val MAX_TASKS = 4

  // fraktor-added: what the workers are.
  type Host = RuntimeTasks | EnteredThreads | PinnedThread

  // The queue of a pinned executor is never rescued, and it stays `Ready` here.
  // fraktor-added: `QueueRescue` of the domain crate without `Never`.
  type Rescue = Ready | Retiring | Reserved

  // `threads` says whether the system starts another thread, `closedFirst` whether the
  // executor was shut down before its runtime ended, and `reporting` counts the panics
  // that the system has not finished to log.
  // fraktor-added: the workers that have not left, their queue, and the contract state that they keep.
  type State = {
    host: Host,
    threads: bool,
    workers: int,
    running: int,
    waiting: int,
    closed: bool,
    closedFirst: bool,
    ended: bool,
    rescue: Rescue,
    reporting: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the executor has started.
  pure def initial(host: Host, threads: bool): State = {
    host: host,
    threads: threads,
    workers: if (host == PinnedThread) 1 else WORKERS,
    running: 0,
    waiting: 0,
    closed: false,
    closedFirst: false,
    ended: false,
    rescue: Ready,
    reporting: 0,
    seen: contract::initial,
  }

  // fraktor-added: the pinned worker has no other thread and waits until its own one has reported.
  pure def isHeld(s: State): bool = s.host == PinnedThread and not(s.threads) and s.reporting > 0

  // fraktor-added: the workers that take a task from the queue when they have none.
  pure def takers(s: State): int =
    if ((s.rescue == Retiring and s.running == 0) or (s.host == RuntimeTasks and s.rescue == Ready) or isHeld(s)) 0
    else s.workers

  // fraktor-added: the workers that the runtime has not polled, so they are on their way to the queue.
  pure def comingIn(s: State): int = if (s.host == RuntimeTasks and s.rescue == Ready) s.workers else 0

  // fraktor-added: the workers that need somebody to wake them.
  pure def asleepIn(s: State): int = s.workers - s.running - comingIn(s) - (if (isHeld(s)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-155
  pure def fed(s: State): State = {
    val free = takers(s) - s.running
    val taken = if (free <= 0) 0 else if (s.waiting < free) s.waiting else free
    { ...s, running: s.running + taken, waiting: s.waiting - taken,
      seen: { ...s.seen, started: s.seen.started + taken } }
  }

  // fraktor-added: the last worker leaves (`QueueRescue::leave`).
  pure def lastLeft(s: State): State =
    if (s.rescue != Reserved and (not(s.closed) or s.waiting > 0) and s.threads) {
      pure val rescued = { ...s, rescue: Reserved, workers: 1 }
      fed(rescued)
    }
    else
      { ...s, workers: 0, closed: true, waiting: 0,
        rescue: if (not(s.closed) or s.waiting > 0) Reserved else s.rescue,
        seen: contract::abandon(s.seen, s.waiting, 0, s.threads) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-139
  pure def idleLeft(s: State): State =
    if (takers(s) > 0 and not(s.closed and s.waiting == 0)) s
    else if ((s.host == RuntimeTasks and s.rescue == Ready) or isHeld(s)) s
    else if (s.running > 0) { ...s, workers: s.running }
    else if (s.workers > 0) lastLeft(s)
    else s

  // fraktor-added: one departure pass suffices. A rescue thread either has an open
  // queue or has already taken the first waiting task in `lastLeft`.
  pure def rested(s: State): State = {
    pure val busy = fed(s)
    idleLeft(busy)
  }

  // The queue of a pinned executor is never rescued, so its worker leaves only a closed and empty one.
  // fraktor-added: `rested` of a pinned executor, without the rules for the other hosts.
  pure def pinnedRested(s: State): State = {
    pure val busy = fed(s)
    if (busy.closed and busy.waiting == 0 and busy.running == 0 and not(isHeld(busy))) { ...busy, workers: 0 }
    else busy
  }

  // fraktor-added: the runtime starts no worker of an executor before `endRuntime`, or the workers are threads.
  action start: bool = {
    nondet host = Set(RuntimeTasks, EnteredThreads).oneOf()
    state' = initial(host, true)
  }

  // fraktor-added: the executor of a process that gets no other thread.
  action startWithoutThreads: bool = state' = initial(RuntimeTasks, false)

  // fraktor-added: a pinned executor.
  action startPinned: bool = state' = initial(PinnedThread, true)

  // fraktor-added: a pinned executor whose first thread is the last one that the system starts.
  action startPinnedWithoutThreads: bool = state' = initial(PinnedThread, false)

  // fraktor-added: the executor of a test.
  action startOn(host: Host): bool = state' = initial(host, true)

  // fraktor-added: the states that the search starts from.
  action init: bool = any { start, startWithoutThreads, startPinned, startPinnedWithoutThreads }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  action submit: bool = all {
    state.seen.taken + state.seen.refused < MAX_TASKS,
    state' =
      if (state.closed) { ...state, seen: contract::refuse(state.seen, true) }
      else {
        val queued = { ...state, waiting: state.waiting + 1, seen: contract::take(state.seen, false) }
        rested(queued)
      },
  }

  // fraktor-added: the task that runs longest ends.
  action finish: bool = all {
    state.running > 0,
    state' = {
      val finished = { ...state, running: state.running - 1 }
      rested(finished)
    },
  }

  // The new thread runs what waits while the old one reports.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:39-41
  action failTask: bool = all {
    state.host == PinnedThread,
    state.running > 0,
    state' = {
      val failed = { ...state, running: state.running - 1, reporting: state.reporting + 1 }
      pinnedRested(failed)
    },
  }

  // The thread that reports ends, or goes on with the worker that it has kept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:872-882
  action endReport: bool = all {
    state.host == PinnedThread,
    state.reporting > 0,
    state' = {
      val heard = { ...state, reporting: state.reporting - 1 }
      pinnedRested(heard)
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-139
  action close: bool = all {
    not(state.closed),
    state' = {
      val shut = { ...state, closed: true, closedFirst: not(state.ended) }
      rested(shut)
    },
  }

  // The threads of a closed queue go on until it is empty (`QueueRescue::retire`).
  // fraktor-added: the runtime ends.
  action endRuntime: bool = all {
    not(state.ended),
    state' = {
      val over = { ...state, ended: true }
      if (state.host == RuntimeTasks) lastLeft(over)
      else if (state.closed or state.host == PinnedThread) over
      else {
        val retiring = { ...over, rescue: Retiring }
        rested(retiring)
      }
    },
  }

  // fraktor-added: nothing is left to happen, so a walk goes on without a change.
  action rest: bool = all {
    state.closed,
    state.ended,
    state.running == 0,
    state.reporting == 0,
    state.seen.taken + state.seen.refused >= MAX_TASKS,
    state' = state,
  }

  // fraktor-added: everything that can happen to the executor.
  action happens: bool = any { submit, finish, failTask, endReport, close, endRuntime, rest }

  // The assertion repeats what the check of the state before has established.
  // fraktor-added: next-state relation of the model.
  action step: bool = all {
    assert(contractKept and kept),
    happens,
  }

  // fraktor-added: keep the first tasks blocked through the end of the runtime and a third submission.
  action retirementStep: bool =
    if (not(state.ended) or state.seen.taken < 3) any { submit, endRuntime }
    else step

  // fraktor-added: negative control, threads that do not hear of the end of the runtime.
  action mutantEndUnheard: bool = all {
    not(state.ended),
    not(state.closed),
    state.host == EnteredThreads,
    state' = { ...state, ended: true },
  }

  // fraktor-added: negative control, idle threads leave a busy worker waiting for the next task.
  action mutantWaitForLast: bool = all {
    state.rescue == Retiring,
    not(state.closed),
    state.running > 0,
    state.running < WORKERS,
    state.seen.taken + state.seen.refused < MAX_TASKS,
    state' = { ...state, workers: state.running, waiting: state.waiting + 1, seen: contract::take(state.seen, false) },
  }

  // fraktor-added: negative control, a last worker that gives up the tasks although a thread could start.
  action mutantEndDropsTasks: bool = all {
    not(state.ended),
    state.host == RuntimeTasks,
    state.waiting > 0,
    state' = { ...state, ended: true, workers: 0, closed: true, waiting: 0,
      seen: contract::abandon(state.seen, state.waiting, 0, state.threads) },
  }

  // fraktor-added: negative control, a shutdown that counts as the end of the runtime.
  action mutantCloseRetires: bool = all {
    not(state.ended),
    not(state.closed),
    state.host == EnteredThreads,
    state.running == 0,
    state' = { ...state, closed: true, closedFirst: true, rescue: Reserved, workers: 0 },
  }

  // fraktor-added: negative control, a pinned thread that reports before it gives its worker away.
  action mutantReportFirst: bool = all {
    state.host == PinnedThread,
    state.threads,
    state.running > 0,
    state.waiting > 0,
    state' = { ...state, running: 0, reporting: state.reporting + 1 },
  }

  // fraktor-added: negative control, a pinned thread that takes its worker and the tasks along.
  action mutantHandOverLost: bool = all {
    state.host == PinnedThread,
    state.threads,
    state.running > 0,
    state.waiting > 0,
    state' = { ...state, running: 0, reporting: state.reporting + 1, workers: 0, closed: true, waiting: 0,
      seen: contract::abandon(state.seen, state.waiting, 0, state.threads) },
  }

  // fraktor-added: negative control, a pinned thread that ends although no other one has taken its worker.
  action mutantKeptWorkerLeaves: bool = all {
    isHeld(state),
    state.waiting > 0,
    state' = { ...state, reporting: state.reporting - 1, workers: 0, closed: true, waiting: 0,
      seen: contract::abandon(state.seen, state.waiting, 0, state.threads) },
  }

  // fraktor-added: walks in which a report may hold up the tasks behind it.
  action mutantStepReportFirst: bool = any { happens, mutantReportFirst }

  // fraktor-added: walks that may lose the worker of a pinned thread.
  action mutantStepHandOverLost: bool = any { happens, mutantHandOverLost }

  // fraktor-added: walks that may lose the worker that no other thread has taken.
  action mutantStepKeptWorkerLeaves: bool = any { happens, mutantKeptWorkerLeaves }

  // fraktor-added: walks that may leave the threads on their own.
  action mutantStepEndUnheard: bool = any { happens, mutantEndUnheard }

  // fraktor-added: walks in which a later submission waits for the last busy thread.
  action mutantStepWaitForLast: bool = any { happens, mutantWaitForLast }

  // fraktor-added: walks that may lose tasks at the end of the runtime.
  action mutantStepEndDropsTasks: bool = any { happens, mutantEndDropsTasks }

  // fraktor-added: walks that may take a shutdown for the end of the runtime.
  action mutantStepCloseRetires: bool = any { happens, mutantCloseRetires }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345
  val contractKept: bool = contract::contractHolds(state.seen, state.waiting, asleepIn(state), comingIn(state))

  // fraktor-added: no task waits for a worker that is gone.
  val waitingHasWorker: bool = state.waiting > 0 implies state.workers > 0

  // fraktor-added: an open queue has a worker, whatever becomes of its runtime.
  val openHasWorker: bool = not(state.closed) implies state.workers > 0

  // fraktor-added: only the end of the runtime brings the thread.
  val rescuedOnlyAfterEnd: bool = state.rescue == Reserved implies state.ended

  // fraktor-added: the threads of an executor that is shut down first run its tasks to the end.
  val closedFirstKeepsThreads: bool =
    (state.host == EnteredThreads and state.closedFirst) implies state.rescue == Ready

  // fraktor-added: tasks are given up only when no thread starts.
  val droppedOnlyWithoutThreads: bool = state.seen.dropped > 0 implies not(state.threads)

  // fraktor-added: the last run wakes the idle threads so that none stays behind.
  val retiredThreadsLeave: bool =
    (state.host == EnteredThreads and state.ended and state.running == 0 and state.rescue != Reserved)
      implies state.workers == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585
  val retiringKeepsCapacity: bool =
    (state.rescue == Retiring and state.running > 0 and (not(state.closed) or state.waiting > 0))
      implies state.workers == WORKERS

  // A log that waits for a task of the executor does not wait for itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:39-41
  val reportHoldsUpNothing: bool =
    (state.host == PinnedThread and state.threads and state.waiting > 0) implies state.running > 0

  // fraktor-added: a panic gives up no task of a pinned executor, and the worker stays until the shutdown.
  val pinnedWorkerStays: bool =
    state.host == PinnedThread implies and {
      state.seen.dropped == 0,
      state.waiting > 0 implies state.workers == 1,
      isHeld(state) implies (state.workers == 1 and state.running == 0 and state.reporting == 1),
    }

  // fraktor-added: a worker runs one task at a time.
  val oneTaskPerWorker: bool = 0 <= state.running and state.running <= state.workers and state.workers <= WORKERS

  // fraktor-added: no count is negative, and only a pinned thread has something to report.
  val countsFitHost: bool = and {
    state.waiting >= 0,
    state.reporting >= 0,
    state.reporting > 0 implies state.host == PinnedThread,
    state.host == EnteredThreads implies state.threads,
  }

  // fraktor-added: until the runtime ends, a closed queue was closed first.
  val closedFirstIsClosed: bool = and {
    state.closedFirst implies state.closed,
    not(state.ended) implies (state.closedFirst iff state.closed),
  }

  // fraktor-added: what each step of the rescue says about the host, the runtime and the workers.
  val rescueFitsHost: bool = and {
    state.host == PinnedThread implies (state.rescue == Ready and state.workers <= 1),
    state.rescue == Retiring implies (state.host == EnteredThreads and state.ended),
    state.rescue == Reserved implies state.workers <= 1,
    (state.rescue == Ready and state.ended and state.host != PinnedThread) implies state.closedFirst,
  }

  // fraktor-added: no worker that is a task of the runtime has been polled, and all leave with the runtime.
  val unpolledWorkersWait: bool = (state.host == RuntimeTasks and state.rescue == Ready) implies and {
    state.running == 0,
    state.workers == (if (state.ended) 0 else WORKERS),
  }

  // fraktor-added: entered threads stay while the queue is open or has tasks, and idle ones leave it after that.
  val enteredThreadsStayForTasks: bool = state.host == EnteredThreads implies and {
    (state.rescue == Ready and (not(state.closed) or state.waiting > 0)) implies state.workers == WORKERS,
    (state.closed and state.waiting == 0) implies state.workers == state.running,
  }

  // fraktor-added: what holds beside the contract. The last five close it under `happens`.
  val kept: bool = and {
    waitingHasWorker,
    openHasWorker,
    rescuedOnlyAfterEnd,
    closedFirstKeepsThreads,
    droppedOnlyWithoutThreads,
    retiredThreadsLeave,
    retiringKeepsCapacity,
    reportHoldsUpNothing,
    pinnedWorkerStays,
    oneTaskPerWorker,
    countsFitHost,
    closedFirstIsClosed,
    rescueFitsHost,
    unpolledWorkersWait,
    enteredThreadsStayForTasks,
  }

  // This is the contract and `kept`, once for the pinned executors and once for the others. Apalache asks
  // the solver once for each part of a conjunction, so it does not ask for every rule of `kept`.
  // fraktor-added: everything that `quint verify` checks.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.waiting, asleepIn(state), comingIn(state)),
    state.host == PinnedThread implies kept,
    state.host != PinnedThread implies kept,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:476-486
  run enteredThreadsRunTasksAtTheSameTimeTest = startOn(EnteredThreads)
    .then(submit).then(submit).expect(state.running == 2 and state.waiting == 0 and invariant)
    .then(submit).expect(state.running == 2 and state.waiting == 1 and invariant)

  // fraktor-added: the tasks that wait, and the ones that come later, get to the thread.
  run endOfRuntimeKeepsTasksTest = startOn(RuntimeTasks)
    .then(submit).then(submit).then(endRuntime)
    .expect(state.workers == 1 and state.running == 1 and state.waiting == 1 and invariant)
    .then(submit).then(finish).then(finish).then(finish)
    .expect(state.seen.started == 3 and state.running == 0 and state.workers == 1 and invariant)
    .then(close).expect(state.workers == 0 and invariant)

  // fraktor-added: a later task runs beside the one that waits for it.
  run laterTaskUnblocksWorkerTest = startOn(EnteredThreads)
    .then(submit).then(endRuntime).expect(state.workers == 2 and state.running == 1 and invariant)
    .then(submit).expect(state.running == 2 and state.waiting == 0 and invariant)
    .then(finish).then(finish).expect(state.workers == 1 and state.rescue == Reserved and invariant)

  // fraktor-added: a worker that finishes while another still runs takes the next task.
  run retiringThreadsShareWorkTest = startOn(EnteredThreads)
    .then(submit).then(submit).then(submit).then(endRuntime)
    .expect(state.workers == 2 and state.waiting == 1 and state.rescue == Retiring and invariant)
    .then(finish).expect(state.running == 2 and state.waiting == 0 and state.rescue == Retiring and invariant)
    .then(finish).then(finish).expect(state.workers == 1 and state.rescue == Reserved and invariant)

  // fraktor-added: a shutdown wins, and no thread is asked for.
  run shutdownFirstStartsNoThreadTest = startOn(EnteredThreads)
    .then(submit).then(submit).then(submit).then(close).then(endRuntime)
    .expect(state.running == 2 and state.waiting == 1 and state.rescue == Ready and invariant)
    .then(finish).expect(state.running == 2 and state.waiting == 0 and invariant)
    .then(finish).then(finish).expect(state.workers == 0 and state.rescue == Ready and invariant)

  // fraktor-added: a shutdown after the end of the runtime gives up no task either.
  run shutdownWhileRetiringKeepsTasksTest = startOn(EnteredThreads)
    .then(submit).then(submit).then(endRuntime).then(submit).then(close).then(finish)
    .expect(state.running == 2 and state.waiting == 0 and state.rescue == Retiring and invariant)
    .then(finish).then(finish).expect(state.workers == 0 and state.seen.started == 3 and invariant)

  // fraktor-added: without a thread nobody is left.
  run endOfRuntimeWithoutThreadsTest = startWithoutThreads
    .then(submit).then(submit).then(endRuntime)
    .expect(state.seen.dropped == 2 and state.closed and state.workers == 0 and invariant)
    .then(submit).expect(state.seen.refused == 1 and invariant)

  // The next thread runs what waits, also while two reports are open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:39-41
  run nextPinnedThreadRunsBeforeTheReportTest = startPinned
    .then(submit).then(submit).then(submit).expect(state.running == 1 and state.waiting == 2 and invariant)
    .then(failTask).expect(state.running == 1 and state.waiting == 1 and state.reporting == 1 and invariant)
    .then(failTask).expect(state.running == 1 and state.waiting == 0 and state.reporting == 2 and invariant)
    .then(endReport).then(finish).then(endReport)
    .expect(state.seen.started == 3 and state.reporting == 0 and state.workers == 1 and invariant)
    .then(close).expect(state.workers == 0 and invariant)

  // fraktor-added: without another thread the old one reports, and then goes on.
  run pinnedThreadGoesOnWithoutAnotherTest = startPinnedWithoutThreads
    .then(submit).then(submit).then(failTask)
    .expect(state.running == 0 and state.waiting == 1 and state.workers == 1 and isHeld(state) and invariant)
    .then(submit).then(endReport)
    .expect(state.running == 1 and state.waiting == 1 and not(isHeld(state)) and invariant)
    .then(failTask).then(close).expect(state.waiting == 1 and state.workers == 1 and invariant)
    .then(endReport).then(finish)
    .expect(state.seen.started == 3 and state.seen.dropped == 0 and state.workers == 0 and invariant)

  // fraktor-added: the end of the runtime does not reach a pinned thread.
  run pinnedThreadOutlivesRuntimeTest = startPinned
    .then(submit).then(submit).then(endRuntime).then(failTask)
    .expect(state.running == 1 and state.rescue == Ready and state.workers == 1 and invariant)

  // fraktor-added: the threads rest on.
  run mutantEndUnheardTest = startOn(EnteredThreads)
    .then(mutantEndUnheard).expect(not(retiredThreadsLeave))

  // fraktor-added: an idle worker leaves instead of taking the task that would unblock the other.
  run mutantWaitForLastTest = startOn(EnteredThreads)
    .then(submit).then(endRuntime).then(mutantWaitForLast)
    .expect(state.waiting == 1 and not(retiringKeepsCapacity))

  // fraktor-added: a stop message is lost.
  run mutantEndDropsTasksTest = startOn(RuntimeTasks)
    .then(submit).then(mutantEndDropsTasks).expect(not(contractKept) and not(droppedOnlyWithoutThreads))

  // fraktor-added: a normal shutdown asks for a thread.
  run mutantCloseRetiresTest = startOn(EnteredThreads)
    .then(mutantCloseRetires).expect(not(rescuedOnlyAfterEnd) and not(closedFirstKeepsThreads))

  // fraktor-added: the task that the log may wait for does not start.
  run mutantReportFirstTest = startPinned
    .then(submit).then(submit).then(mutantReportFirst)
    .expect(not(reportHoldsUpNothing) and not(contractKept))

  // fraktor-added: the task behind the one that panicked is lost.
  run mutantHandOverLostTest = startPinned
    .then(submit).then(submit).then(mutantHandOverLost)
    .expect(not(pinnedWorkerStays) and not(droppedOnlyWithoutThreads))

  // fraktor-added: the failed start of a thread takes the tasks along.
  run mutantKeptWorkerLeavesTest = startPinnedWithoutThreads
    .then(submit).then(submit).then(failTask).then(mutantKeptWorkerLeaves)
    .expect(not(pinnedWorkerStays) and droppedOnlyWithoutThreads)
}
