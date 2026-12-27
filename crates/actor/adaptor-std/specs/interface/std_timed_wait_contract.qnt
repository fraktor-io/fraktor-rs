// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A blocking wait with a limit, as `Cluster` waits for its core actor while the extension starts.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228, actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
// spec: cluster/src/test/scala/org/apache/pekko/cluster/StartupWithOneThreadSpec.scala:63-90
// Differences: a caller that cannot be blocked is refused, as the note below says.
//
// CAUTION: every JVM thread can block, so Pekko waits on any caller. A host with one execution context
// (Embassy, WebAssembly) runs the actors on the context that would wait. fraktor refuses the wait there
// at once with a typed error, and leaves the signal as it is (2026-12-27, #884).
// See docs/pekko-differences/884-single-context-timed-wait.yaml.
module std_timed_wait_contract {
  // fraktor-added: bound of the raises and tasks in one run of the model.
  pure val MAX_RAISES = 4

  // fraktor-added: the callers a run may start with.
  pure val CALLERS: Set[Caller] = Set(PoolWorker, OwnThread, SingleContext)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
  type Caller = PoolWorker | OwnThread | SingleContext

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  type Wait = Idle | Waiting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  type Answer = NotAsked | Signaled | TimedOut | Refused

  // fraktor-added: one record. `raises` and `taken` count the raises and the waits they ended, `submitted`
  // and `ran` the tasks that were given to the pool of one worker and those that ran.
  type State = {
    caller: Caller,
    raised: bool,
    wait: Wait,
    answer: Answer,
    raises: int,
    taken: int,
    submitted: int,
    ran: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the state before the first wait of `caller`.
  pure def initialFor(caller: Caller): State = {
    caller: caller,
    raised: false,
    wait: Idle,
    answer: NotAsked,
    raises: 0,
    taken: 0,
    submitted: 0,
    ran: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  pure def afterRaise(s: State): State =
    if (s.wait == Waiting) { ...s, raises: s.raises + 1, taken: s.taken + 1, wait: Idle, answer: Signaled }
    else { ...s, raises: s.raises + 1, raised: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
  pure def afterTask(s: State): State = { ...s, submitted: s.submitted + 1, ran: s.ran + 1 }

  // fraktor-added: a raise that came before the wait is kept for it, and the wait takes it.
  pure def afterTaking(s: State): State = { ...s, raised: false, taken: s.taken + 1, answer: Signaled }

  // fraktor-added: any caller.
  action init: bool = {
    nondet caller = CALLERS.oneOf()
    state' = initialFor(caller)
  }

  // fraktor-added: the wait runs on the one worker of the pool.
  action initPoolWorker: bool = state' = initialFor(PoolWorker)

  // fraktor-added: the wait runs on a thread outside the pool.
  action initOwnThread: bool = state' = initialFor(OwnThread)

  // fraktor-added: the host has one execution context.
  action initSingleContext: bool = state' = initialFor(SingleContext)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action raiseFromOutside: bool = all {
    state.raises < MAX_RAISES,
    state' = afterRaise(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
  action raiseFromPool: bool = all {
    state.raises < MAX_RAISES,
    state' = afterTask(afterRaise(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitLong: bool = all {
    state.wait == Idle,
    state.caller != SingleContext,
    state' = if (state.raised) afterTaking(state) else { ...state, wait: Waiting },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  action waitPastLimit: bool = all {
    state.wait == Idle,
    state.caller != SingleContext,
    state' = if (state.raised) afterTaking(state) else { ...state, answer: TimedOut },
  }

  // fraktor-added: the difference that the header records.
  action waitRefused: bool = all {
    state.caller == SingleContext,
    state' = { ...state, answer: Refused },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    raiseFromOutside,
    raiseFromPool,
    waitLong,
    waitPastLimit,
    waitRefused,
  }

  // fraktor-added: negative control, the pool does not make up for the waiting worker, so the task that
  // raises the signal stays queued behind the wait.
  action mutantStarvedTask: bool = all {
    state.wait == Waiting,
    state.submitted == state.ran,
    state' = { ...state, submitted: state.submitted + 1 },
  }

  // fraktor-added: negative control, a wait that passed its limit says that the signal was raised.
  action mutantTimeoutAsSignal: bool = all {
    not(state.raised),
    state.wait == Idle,
    state' = { ...state, answer: Signaled, taken: state.taken + 1 },
  }

  // fraktor-added: negative control, a wait leaves the signal raised for the next one.
  action mutantKeepsRaise: bool = all {
    state.raised,
    state.wait == Idle,
    state' = { ...state, answer: Signaled, taken: state.taken + 1 },
  }

  // fraktor-added: negative control, a refused wait looks like one that passed its limit.
  action mutantRefusalAsTimeout: bool = all {
    state.caller == SingleContext,
    state' = { ...state, answer: TimedOut },
  }

  // fraktor-added: next-state relation with `mutantStarvedTask`.
  action mutantStepStarvedTask: bool = any { waitLong, mutantStarvedTask }

  // fraktor-added: next-state relation with `mutantTimeoutAsSignal`.
  action mutantStepTimeoutAsSignal: bool = any { waitPastLimit, mutantTimeoutAsSignal }

  // fraktor-added: next-state relation with `mutantKeepsRaise`.
  action mutantStepKeepsRaise: bool = any { raiseFromOutside, mutantKeepsRaise }

  // fraktor-added: next-state relation with `mutantRefusalAsTimeout`.
  action mutantStepRefusalAsTimeout: bool = any { raiseFromOutside, mutantRefusalAsTimeout }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  val signaledOnlyByARaise: bool = and {
    state.taken + (if (state.raised) 1 else 0) <= state.raises,
    state.answer == Signaled implies state.taken > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  val noRaiseIsMissed: bool = state.wait == Waiting implies not(state.raised)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:214-232
  val poolRunsEveryTask: bool = state.ran == state.submitted

  // fraktor-added: the difference that the header records.
  val refusedExactlyWhereNobodyCanWait: bool =
    if (state.caller == SingleContext) state.wait == Idle and state.answer.in(Set(NotAsked, Refused))
    else state.answer != Refused

  // fraktor-added: the promises together.
  val invariant: bool = and {
    signaledOnlyByARaise,
    noRaiseIsMissed,
    poolRunsEveryTask,
    refusedExactlyWhereNobodyCanWait,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/test/scala/org/apache/pekko/cluster/StartupWithOneThreadSpec.scala:63-90
  run poolOfOneRaisesTest = initPoolWorker
    .then(waitLong).expect(state.wait == Waiting and invariant)
    .then(raiseFromPool).expect(state.answer == Signaled and state.ran == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:217-228
  run limitPassesTest = initOwnThread
    .then(waitPastLimit).expect(state.answer == TimedOut and invariant)
    .then(raiseFromOutside).then(waitPastLimit).expect(state.answer == Signaled and invariant)
    .then(waitPastLimit).expect(state.answer == TimedOut and invariant)

  // fraktor-added: the refusal leaves a raised signal raised.
  run refusedTest = initSingleContext
    .then(raiseFromOutside).then(waitRefused)
    .expect(state.answer == Refused and state.raised and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantStarvedTaskTest = initPoolWorker.then(waitLong).then(mutantStarvedTask).expect(not(poolRunsEveryTask))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeoutAsSignalTest = initOwnThread.then(mutantTimeoutAsSignal).expect(not(signaledOnlyByARaise))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsRaiseTest = initOwnThread
    .then(raiseFromOutside).then(mutantKeepsRaise).expect(not(signaledOnlyByARaise))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalAsTimeoutTest = initSingleContext
    .then(mutantRefusalAsTimeout).expect(not(refusedExactlyWhereNobodyCanWait))
}
