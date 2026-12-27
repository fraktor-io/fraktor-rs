// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A blocking wait with a limit on the signal of Tokio, asked by threads inside and outside a runtime.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228, actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
// spec: cluster/src/test/scala/org/apache/pekko/cluster/StartupWithOneThreadSpec.scala:63-90
// Differences: a thread of a runtime is refused where it would have to block, as the note below says.
//
// CAUTION: every JVM thread can block, and a fork-join pool makes up for a blocked worker. A Tokio runtime
// does not, so the task that raises the signal could be behind the wait. fraktor refuses such a wait at once
// with a typed error, and leaves the signal as it is (2026-12-27, #884).
// See docs/pekko-differences/884-single-context-timed-wait.yaml.
//
// A raise that is already there is taken on every thread, because that needs no blocking. So a refusal is
// only ever the answer to a wait that found no raise.
module tokio_timed_wait_contract {
  // fraktor-added: the threads of a runtime. A `BlockingThread` runs a closure of `spawn_blocking`.
  pure val RUNTIME_THREADS: Set[Caller] = Set(CurrentThread, Worker, BlockingThread)

  // fraktor-added: every thread that raises the signal or waits for it.
  pure val THREADS: Set[Caller] = RUNTIME_THREADS.union(Set(OutsideThread))

  // fraktor-added: the kinds of threads that Tokio has, and a thread outside every runtime.
  type Caller = OutsideThread | CurrentThread | Worker | BlockingThread

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  type Answer = NotAsked | Signaled | TimedOut | Refused

  // fraktor-added: one record. `blocked` has the threads that sleep in a wait, `answer` is the last answer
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterRaise(s: State): State =
    if (s.raised) s
    else if (s.blocked == Set()) { ...s, raised: true, raises: s.raises + 1 }
    else {
      ...s, blocked: Set(), answer: Signaled, asker: OutsideThread, raises: s.raises + 1, taken: s.taken + 1
    }

  // fraktor-added: a raise that came before the wait is kept for it, and the wait takes it on any thread.
  pure def afterTaking(s: State, thread: Caller): State =
    { ...s, raised: false, answer: Signaled, asker: thread, taken: s.taken + 1 }

  // fraktor-added: the difference that the header records.
  pure def afterRefusal(s: State, thread: Caller): State = { ...s, answer: Refused, asker: thread }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterLongWait(s: State, thread: Caller): State =
    if (s.raised) afterTaking(s, thread)
    else if (thread.in(RUNTIME_THREADS)) afterRefusal(s, thread)
    else { ...s, blocked: s.blocked.union(Set(thread)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterShortWait(s: State, thread: Caller): State =
    if (s.raised) afterTaking(s, thread)
    else if (thread.in(RUNTIME_THREADS)) afterRefusal(s, thread)
    else { ...s, answer: TimedOut, asker: thread }

  // fraktor-added: nobody waits, and the signal is low.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action raise: bool = {
    nondet thread = THREADS.oneOf()
    all {
      not(thread.in(state.blocked)),
      state' = afterRaise(state),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitLong: bool = {
    nondet thread = THREADS.oneOf()
    all {
      not(thread.in(state.blocked)),
      state' = afterLongWait(state, thread),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitPastLimit: bool = {
    nondet thread = THREADS.oneOf()
    all {
      not(thread.in(state.blocked)),
      state' = afterShortWait(state, thread),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { raise, waitLong, waitPastLimit }

  // fraktor-added: negative control, a thread of a runtime blocks, and with it the tasks of the runtime.
  action mutantBlocksRuntime: bool = {
    nondet thread = RUNTIME_THREADS.oneOf()
    all {
      not(state.raised),
      not(thread.in(state.blocked)),
      state' = { ...state, blocked: state.blocked.union(Set(thread)) },
    }
  }

  // fraktor-added: negative control, a refused wait lowers a raised signal, so no wait ever sees the raise.
  action mutantRefusalTakesRaise: bool = {
    nondet thread = RUNTIME_THREADS.oneOf()
    all {
      state.raised,
      state' = { ...afterRefusal(state, thread), raised: false },
    }
  }

  // fraktor-added: negative control, a refused wait looks like one that passed its limit.
  action mutantRefusalAsTimeout: bool = {
    nondet thread = RUNTIME_THREADS.oneOf()
    all {
      not(state.raised),
      state' = { ...state, answer: TimedOut, asker: thread },
    }
  }

  // fraktor-added: negative control, a wait on a runtime leaves the signal raised for the next one.
  action mutantKeepsRaise: bool = {
    nondet thread = RUNTIME_THREADS.oneOf()
    all {
      state.raised,
      state' = { ...afterTaking(state, thread), raised: true },
    }
  }

  // fraktor-added: next-state relation with `mutantBlocksRuntime`.
  action mutantStepBlocksRuntime: bool = any { raise, mutantBlocksRuntime }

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
  val noRuntimeThreadBlocks: bool = and {
    state.blocked.subseteq(Set(OutsideThread)),
    state.answer == TimedOut implies state.asker == OutsideThread,
    state.answer == Refused implies state.asker.in(RUNTIME_THREADS),
  }

  // fraktor-added: the promises together.
  val invariant: bool = and {
    everyRaiseEndsOneWait,
    noRaiseIsMissed,
    noRuntimeThreadBlocks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  run raiseEndsABlockedWaitTest = init
    .then(state' = afterLongWait(state, OutsideThread)).expect(state.blocked == Set(OutsideThread) and invariant)
    .then(raise).expect(state.answer == Signaled and state.blocked == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  run limitPassesTest = init
    .then(state' = afterShortWait(state, OutsideThread)).expect(state.answer == TimedOut and invariant)

  // fraktor-added: a refusal leaves the wait of another thread alone, and the next raise ends that wait.
  run refusalDuringAWaitTest = init
    .then(state' = afterLongWait(state, OutsideThread))
    .then(state' = afterLongWait(state, Worker))
    .expect(state.answer == Refused and state.blocked == Set(OutsideThread) and invariant)
    .then(raise).expect(state.answer == Signaled and state.asker == OutsideThread and invariant)

  // fraktor-added: a thread of a runtime takes a raise that is there, and is refused once it is gone.
  run runtimeTakesARaiseOnceTest = init
    .then(raise)
    .then(state' = afterLongWait(state, CurrentThread)).expect(state.answer == Signaled and invariant)
    .then(state' = afterLongWait(state, BlockingThread)).expect(state.answer == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantBlocksRuntimeTest = init.then(mutantBlocksRuntime).expect(not(noRuntimeThreadBlocks))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalTakesRaiseTest = init
    .then(raise).then(mutantRefusalTakesRaise).expect(not(everyRaiseEndsOneWait))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalAsTimeoutTest = init.then(mutantRefusalAsTimeout).expect(not(noRuntimeThreadBlocks))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsRaiseTest = init.then(raise).then(mutantKeepsRaise).expect(not(everyRaiseEndsOneWait))
}
