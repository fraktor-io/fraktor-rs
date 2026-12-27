// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A blocking wait with a limit on the signal of Tokio, asked by threads inside and outside a runtime.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228, actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
// spec: cluster/src/test/scala/org/apache/pekko/cluster/StartupWithOneThreadSpec.scala:63-90
// Differences: the thread of a current-thread runtime is refused, as the note below says.
//
// CAUTION: every JVM thread can block, so Pekko waits on any caller. A current-thread runtime of Tokio has
// one execution context, which would run the task that raises the signal. fraktor refuses the wait there at
// once with a typed error, and leaves the signal as it is (2026-12-27, #884).
// See docs/pekko-differences/884-single-context-timed-wait.yaml.
//
// A multi-thread runtime makes up for a waiting worker, as Pekko's fork-join pool does. A raise that is
// already there is taken on every thread, because that needs no blocking. So a refusal is only ever the
// answer to a wait that found no raise.
module tokio_timed_wait_contract {
  // fraktor-added: every thread that raises the signal or waits for it. `Worker` is the one worker of a
  // multi-thread runtime, and `BlockingThread` runs a closure of its `spawn_blocking`.
  pure val THREADS: Set[Caller] = Set(OutsideThread, CurrentThread, Worker, BlockingThread)

  // fraktor-added: the kinds of threads that Tokio has, and a thread outside every runtime.
  type Caller = OutsideThread | CurrentThread | Worker | BlockingThread

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  type Answer = NotAsked | Signaled | TimedOut | Refused

  // fraktor-added: one record. `blocked` has the thread that sleeps in a wait, `answer` is the last answer
  // and `asker` the thread that got it. `raises` counts the raises that found the signal low, `taken` the
  // waits that a raise ended.
  type State = {
    raised: bool,
    blocked: Set[Caller],
    answer: Answer,
    asker: Caller,
    raises: int,
    taken: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the state before the first wait.
  pure val initial: State = {
    raised: false,
    blocked: Set(),
    answer: NotAsked,
    asker: OutsideThread,
    raises: 0,
    taken: 0,
  }

  // fraktor-added: a raise ends one of the waits, and Tokio does not say which. So the model has one at a time.
  pure def canBegin(s: State, thread: Caller): bool = thread == CurrentThread or s.blocked == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterRaise(s: State): State =
    if (s.raised) s
    else if (s.blocked == Set()) { ...s, raised: true, raises: s.raises + 1 }
    else {
      ...s,
      blocked: Set(),
      answer: Signaled,
      asker: s.blocked.fold(s.asker, (_, thread) => thread),
      raises: s.raises + 1,
      taken: s.taken + 1,
    }

  // fraktor-added: a raise that came before the wait is kept for it, and the wait takes it on any thread.
  pure def afterTaking(s: State, thread: Caller): State =
    { ...s, raised: false, answer: Signaled, asker: thread, taken: s.taken + 1 }

  // fraktor-added: the difference that the header records.
  pure def afterRefusal(s: State, thread: Caller): State = { ...s, answer: Refused, asker: thread }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterLongWait(s: State, thread: Caller): State =
    if (s.raised) afterTaking(s, thread)
    else if (thread == CurrentThread) afterRefusal(s, thread)
    else { ...s, blocked: Set(thread) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterShortWait(s: State, thread: Caller): State =
    if (s.raised) afterTaking(s, thread)
    else if (thread == CurrentThread) afterRefusal(s, thread)
    else { ...s, answer: TimedOut, asker: thread }

  // fraktor-added: nobody waits, and the signal is low.
  action init: bool = state' = initial

  // fraktor-added: `thread` raises the signal. It may be the worker that waits, because a runtime of one
  // worker still runs its tasks.
  action raise: bool = {
    nondet thread = THREADS.oneOf()
    all {
      thread.in(THREADS),
      state' = afterRaise(state),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitLong: bool = {
    nondet thread = THREADS.oneOf()
    all {
      canBegin(state, thread),
      state' = afterLongWait(state, thread),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitPastLimit: bool = {
    nondet thread = THREADS.oneOf()
    all {
      canBegin(state, thread),
      state' = afterShortWait(state, thread),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { raise, waitLong, waitPastLimit }

  // fraktor-added: negative control, the thread of a current-thread runtime blocks, and with it every task.
  action mutantBlocksCurrentThread: bool = {
    nondet thread = Set(CurrentThread).oneOf()
    all {
      not(state.raised),
      state.blocked == Set(),
      state' = { ...state, blocked: Set(thread) },
    }
  }

  // fraktor-added: negative control, a multi-thread runtime is refused as if it had one execution context.
  action mutantRefusesMultiThread: bool = {
    nondet thread = Set(Worker, BlockingThread).oneOf()
    all {
      not(state.raised),
      state' = afterRefusal(state, thread),
    }
  }

  // fraktor-added: negative control, the runtime does not make up for its waiting worker, so the task that
  // raises the signal stays behind the wait.
  action mutantStarvesTask: bool = {
    nondet thread = Set(Worker).oneOf()
    all {
      state.blocked == Set(thread),
      state' = { ...state, raises: state.raises + 1 },
    }
  }

  // fraktor-added: negative control, a refused wait lowers a raised signal, so no wait ever sees the raise.
  action mutantRefusalTakesRaise: bool = {
    nondet thread = Set(CurrentThread).oneOf()
    all {
      state.raised,
      state' = { ...afterRefusal(state, thread), raised: false },
    }
  }

  // fraktor-added: negative control, a refused wait looks like one that passed its limit.
  action mutantRefusalAsTimeout: bool = {
    nondet thread = Set(CurrentThread).oneOf()
    all {
      not(state.raised),
      state' = { ...state, answer: TimedOut, asker: thread },
    }
  }

  // fraktor-added: negative control, a wait leaves the signal raised for the next one.
  action mutantKeepsRaise: bool = {
    nondet thread = THREADS.oneOf()
    all {
      state.raised,
      state' = { ...afterTaking(state, thread), raised: true },
    }
  }

  // fraktor-added: next-state relation with `mutantBlocksCurrentThread`.
  action mutantStepBlocksCurrentThread: bool = any { raise, mutantBlocksCurrentThread }

  // fraktor-added: next-state relation with `mutantRefusesMultiThread`.
  action mutantStepRefusesMultiThread: bool = any { raise, mutantRefusesMultiThread }

  // fraktor-added: next-state relation with `mutantStarvesTask`.
  action mutantStepStarvesTask: bool = any { waitLong, mutantStarvesTask }

  // fraktor-added: next-state relation with `mutantRefusalTakesRaise`.
  action mutantStepRefusalTakesRaise: bool = any { raise, mutantRefusalTakesRaise }

  // fraktor-added: next-state relation with `mutantRefusalAsTimeout`.
  action mutantStepRefusalAsTimeout: bool = any { raise, mutantRefusalAsTimeout }

  // fraktor-added: next-state relation with `mutantKeepsRaise`.
  action mutantStepKeepsRaise: bool = any { raise, mutantKeepsRaise }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  val everyRaiseEndsOneWait: bool = state.raises == state.taken + (if (state.raised) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  val noRaiseIsMissed: bool = state.blocked != Set() implies not(state.raised)

  // fraktor-added: the difference that the header records.
  val onlyCurrentThreadIsRefused: bool = and {
    not(CurrentThread.in(state.blocked)),
    state.answer == TimedOut implies state.asker != CurrentThread,
    state.answer == Refused implies state.asker == CurrentThread,
  }

  // fraktor-added: the promises together.
  val invariant: bool = and {
    everyRaiseEndsOneWait,
    noRaiseIsMissed,
    onlyCurrentThreadIsRefused,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  run raiseEndsABlockedWaitTest = init
    .then(state' = afterLongWait(state, OutsideThread)).expect(state.blocked == Set(OutsideThread) and invariant)
    .then(raise).expect(state.answer == Signaled and state.blocked == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  run limitPassesTest = init
    .then(state' = afterShortWait(state, OutsideThread)).expect(state.answer == TimedOut and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
  run onlyWorkerWaitsTest = init
    .then(state' = afterLongWait(state, Worker)).expect(state.blocked == Set(Worker) and invariant)
    .then(raise).expect(state.answer == Signaled and state.asker == Worker and invariant)

  // fraktor-added: a refusal leaves the wait of another thread alone, and the next raise ends that wait.
  run refusalDuringAWaitTest = init
    .then(state' = afterLongWait(state, BlockingThread))
    .then(state' = afterLongWait(state, CurrentThread))
    .expect(state.answer == Refused and state.blocked == Set(BlockingThread) and invariant)
    .then(raise).expect(state.answer == Signaled and state.asker == BlockingThread and invariant)

  // fraktor-added: a current-thread runtime takes a raise that is there, and is refused once it is gone.
  run currentThreadTakesARaiseOnceTest = init
    .then(raise)
    .then(state' = afterLongWait(state, CurrentThread)).expect(state.answer == Signaled and invariant)
    .then(state' = afterLongWait(state, CurrentThread)).expect(state.answer == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantBlocksCurrentThreadTest = init
    .then(mutantBlocksCurrentThread).expect(not(onlyCurrentThreadIsRefused))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusesMultiThreadTest = init
    .then(mutantRefusesMultiThread).expect(not(onlyCurrentThreadIsRefused))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStarvesTaskTest = init
    .then(state' = afterLongWait(state, Worker)).then(mutantStarvesTask).expect(not(everyRaiseEndsOneWait))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalTakesRaiseTest = init
    .then(raise).then(mutantRefusalTakesRaise).expect(not(everyRaiseEndsOneWait))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalAsTimeoutTest = init.then(mutantRefusalAsTimeout).expect(not(onlyCurrentThreadIsRefused))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsRaiseTest = init.then(raise).then(mutantKeepsRaise).expect(not(everyRaiseEndsOneWait))
}
