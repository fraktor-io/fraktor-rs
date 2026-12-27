// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A `SerializedSuspendableExecutionContext` over a context that may fail to take its sweep.
//
// - A sweep is one run on the underlying context. It runs tasks while the state is On, at most
//   `throughput` of them, then clears On, and submits itself again if tasks wait and nothing
//   suspends it. A task that suspends the context ends its sweep.
// - `attach` sets On before it calls `context.execute`, and nothing takes that back. So a failure
//   of the underlying context leaves the state On and the tasks queued.
// - The failure leaves the call that submits: `execute` or `resume`. At the end of a sweep it
//   leaves `run`, to the context that runs the sweep.
// - A context that rejects the sweep never runs it, so nothing submits again. A context that takes
//   the sweep and has no thread for it (the `OutOfMemoryError` of a thread's start) may run it later.
//
// The model takes a sweep as one step. A resume that lands between a task and the sweep's next state
// check, which lets that sweep go on, is outside it, and so is a context that runs the sweep before
// its `execute` returns.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:46-111
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:259-341
// Differences: none.
module serialized_suspendable_execution_context_contract {
  // fraktor-added: bound of the tasks in one run of the model.
  pure val MAX_TASKS = 6

  // fraktor-added: the largest `throughput` of the model.
  pure val MAX_THROUGHPUT = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:76-91
  type Task = { id: int, suspends: bool }

  // What the underlying context does with a sweep, and what a call then gives its caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:93
  type Answer = Accepted | Rejected | WithoutThread

  // fraktor-added: what a sweep leaves behind.
  type Swept = { tasks: List[Task], isSuspended: bool, ran: List[Task] }

  // `pending` counts the sweeps that the underlying context has still to run, and `submissions` its
  // `execute` calls. `answer` is the end of the last `execute` or `resume`, and `report` is what the
  // last sweep left to the context. `isLost`, `isTold`, `lastSweep` and `sweptSuspended` are ghosts.
  // fraktor-added: one record for what the caller and the underlying context can see.
  type State = {
    throughput: int, queued: List[Task], isOn: bool, isSuspended: bool, pending: int, submissions: int,
    ran: List[int], answer: Answer, report: Answer, isLost: bool, isTold: bool, lastSweep: List[Task],
    sweptSuspended: bool, nextId: int
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:46-55
  pure def created(throughput: int): State = {
    throughput: throughput, queued: [], isOn: false, isSuspended: false, pending: 0, submissions: 0,
    ran: [], answer: Accepted, report: Accepted, isLost: false, isTold: false, lastSweep: [],
    sweptSuspended: false, nextId: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:93
  pure def attaches(s: State): bool = s.queued.length() > 0 and not(s.isOn) and not(s.isSuspended)

  // `state.compareAndSet(Off, On)` comes first, and `context.execute(this)` may throw behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:93
  pure def attached(s: State, given: Answer): State =
    if (attaches(s)) {
      ...s,
      isOn: true,
      submissions: s.submissions + 1,
      pending: if (given == Rejected) s.pending else s.pending + 1,
      isLost: given == Rejected,
    } else s

  // fraktor-added: a context can answer only a submission.
  pure def mayAnswer(s: State, given: Answer): bool = attaches(s) or given == Accepted

  // fraktor-added: a caller or a context that gets a rejection knows that the sweep is lost.
  pure def told(s: State, given: Answer): bool = s.isTold or given == Rejected

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:94-96
  pure def withTask(s: State, suspends: bool): State =
    { ...s, queued: s.queued.append({ id: s.nextId, suspends: suspends }), nextId: s.nextId + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:94-96
  pure def executed(s: State, suspends: bool, given: Answer): State =
    { ...attached(withTask(s, suspends), given), answer: given, isTold: told(s, given) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:60-70
  pure def resumed(s: State, given: Answer): State =
    { ...attached({ ...s, isSuspended: false }, given), answer: given, isTold: told(s, given) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-88
  pure def sweepOf(limit: int, heedsSuspend: bool, s: State): Swept =
    range(0, MAX_THROUGHPUT).foldl({ tasks: s.queued, isSuspended: s.isSuspended, ran: [] }, (swept, i) =>
      if (i >= limit or (heedsSuspend and swept.isSuspended) or swept.tasks.length() == 0) swept
      else {
        tasks: swept.tasks.tail(),
        isSuspended: swept.isSuspended or swept.tasks.head().suspends,
        ran: swept.ran.append(swept.tasks.head()),
      })

  // The state once On is cleared, before `attach`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:89-90
  pure def afterRun(s: State, swept: Swept): State = {
    ...s,
    queued: swept.tasks,
    isOn: false,
    isSuspended: swept.isSuspended,
    pending: s.pending - 1,
    ran: s.ran.concat(swept.ran.foldl([], (ids, task) => ids.append(task.id))),
    lastSweep: swept.ran,
    sweptSuspended: s.isSuspended,
  }

  // The state that the end of a sweep attaches from.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-91
  pure def cleared(s: State): State = afterRun(s, sweepOf(s.throughput, true, s))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-93
  pure def ended(s: State, given: Answer): State =
    { ...attached(s, given), report: given, isTold: told(s, given) }

  // fraktor-added: starts the model at a given `throughput`.
  action initWith(throughput: int): bool = state' = created(throughput)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:46-55
  action init: bool = {
    nondet throughput = 1.to(3).oneOf()
    initWith(throughput)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:94-96
  action execute(suspends: bool, given: Answer): bool = all {
    state.nextId < MAX_TASKS,
    mayAnswer(withTask(state, suspends), given),
    state' = executed(state, suspends, given),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:76
  action suspend: bool = state' = { ...state, isSuspended: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:70
  action resume(given: Answer): bool = all {
    mayAnswer({ ...state, isSuspended: false }, given),
    state' = resumed(state, given),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-91
  action sweep(given: Answer): bool = {
    val after = cleared(state)
    all { state.pending > 0, mayAnswer(after, given), state' = ended(after, given) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet suspends = Set(true, false).oneOf()
    nondet given = Set(Accepted, Rejected, WithoutThread).oneOf()
    any { execute(suspends, given), suspend, resume(given), sweep(given) }
  }

  // fraktor-added: the walks that nothing suspends, so that a sweep submits itself again and the
  // context fails to take it.
  action crowdedStep: bool = {
    nondet suspends = Set(false).oneOf()
    nondet given = Set(Accepted, Rejected, WithoutThread).oneOf()
    any { execute(suspends, given), sweep(given) }
  }

  // fraktor-added: negative control, a sweep that runs more than `throughput` tasks.
  action mutantSweepIgnoresThroughput: bool = {
    val swept = sweepOf(MAX_THROUGHPUT, true, state)
    all {
      state.pending > 0,
      swept.ran.length() > state.throughput,
      state' = ended(afterRun(state, swept), Accepted),
    }
  }

  // fraktor-added: negative control, a sweep that goes on after a task suspended the context.
  action mutantSweepRunsWhileSuspended: bool = {
    val swept = sweepOf(state.throughput, false, state)
    all {
      state.pending > 0,
      swept.ran.length() > sweepOf(state.throughput, true, state).ran.length(),
      state' = ended(afterRun(state, swept), Accepted),
    }
  }

  // fraktor-added: negative control, a sweep that leaves tasks and does not submit itself again.
  action mutantSweepDoesNotResubmit: bool = {
    val after = cleared(state)
    all { state.pending > 0, attaches(after), state' = { ...after, report: Accepted } }
  }

  // fraktor-added: negative control, a rejection that sets the state back to Off.
  action mutantRejectionClearsOn: bool = all {
    state.nextId < MAX_TASKS,
    attaches(withTask(state, false)),
    state' = { ...executed(state, false, Rejected), isOn: false },
  }

  // fraktor-added: negative control, a rejection that takes the task out of the queue.
  action mutantRejectionDropsTheTask: bool = all {
    state.nextId < MAX_TASKS,
    attaches(withTask(state, false)),
    state' = { ...executed(state, false, Rejected), queued: state.queued },
  }

  // fraktor-added: negative control, a rejection that the caller does not hear of.
  action mutantRejectionIsHidden: bool = all {
    state.nextId < MAX_TASKS,
    attaches(withTask(state, false)),
    state' = { ...executed(state, false, Rejected), answer: Accepted, isTold: state.isTold },
  }

  // fraktor-added: negative control, a rejection at the end of a sweep that nobody hears of.
  action mutantSweepRejectionIsHidden: bool = {
    val after = cleared(state)
    all {
      state.pending > 0,
      attaches(after),
      state' = { ...ended(after, Rejected), report: Accepted, isTold: state.isTold },
    }
  }

  // fraktor-added: negative control, a sweep without a thread that counts as rejected.
  action mutantKeptSweepIsLost: bool = all {
    state.nextId < MAX_TASKS,
    attaches(withTask(state, false)),
    state' = { ...executed(state, false, WithoutThread), pending: state.pending },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSweepIgnoresThroughput: bool = any { step, mutantSweepIgnoresThroughput }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSweepRunsWhileSuspended: bool = any { step, mutantSweepRunsWhileSuspended }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSweepDoesNotResubmit: bool = any { step, mutantSweepDoesNotResubmit }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRejectionClearsOn: bool = any { step, mutantRejectionClearsOn }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRejectionDropsTheTask: bool = any { step, mutantRejectionDropsTheTask }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRejectionIsHidden: bool = any { step, mutantRejectionIsHidden }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSweepRejectionIsHidden: bool = any { step, mutantSweepRejectionIsHidden }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptSweepIsLost: bool = any { step, mutantKeptSweepIsLost }

  // One sweep at a time. The state is On while one is pending, and for good once one is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:56-63
  val serialSweeps: bool = and {
    state.pending.in(Set(0, 1)),
    state.isOn iff (state.pending == 1 or state.isLost),
    state.isLost implies state.pending == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:79-80
  val sweepWithinThroughput: bool = state.lastSweep.length() <= state.throughput

  // A sweep that starts suspended runs nothing, and a suspending task is the last of its sweep.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:316-340
  val suspensionEndsSweep: bool = and {
    state.sweptSuspended implies state.lastSweep.length() == 0,
    state.lastSweep.indices().forall(i =>
      i == state.lastSweep.length() - 1 or not(state.lastSweep[i].suspends)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:303-314
  val runsInOrder: bool = state.ran.indices().forall(i => state.ran[i] == i)

  // Also a task whose sweep the context did not take stays queued: `add` comes before `attach`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:94-96
  val keepsEveryTask: bool = state.ran.length() + state.queued.length() == state.nextId

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:89-93
  val noTaskLeftBehind: bool = (not(state.isOn) and not(state.isSuspended)) implies state.queued.length() == 0

  // The throw of `context.execute` leaves `attach`, which nothing catches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:93-96
  val aLostSweepIsTold: bool = state.isLost implies state.isTold

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    serialSweeps,
    sweepWithinThroughput,
    suspensionEndsSweep,
    runsInOrder,
    keepsEveryTask,
    noTaskLeftBehind,
    aLostSweepIsTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:260-278
  run beSuspendableAndResumableTest = initWith(1)
    .then(execute(false, Accepted))
    .then(execute(true, Accepted))
    .then(sweep(Accepted))
    .then(sweep(Accepted))
    .then(execute(false, Accepted))
    .then(execute(false, Accepted))
    .expect(invariant and state.queued.length() == 2 and state.ran == [0, 1])
    .then(resume(Accepted))
    .then(sweep(Accepted))
    .then(sweep(Accepted))
    .then(execute(false, Accepted))
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [0, 1, 2, 3, 4] and state.queued == [] and state.submissions == 5)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:280-301
  run executeThroughputPerSweepTest = initWith(3)
    .then(suspend)
    .then(6.reps(_ => execute(false, Accepted)))
    .then(resume(Accepted))
    .then(2.reps(_ => sweep(Accepted)))
    .expect(invariant and state.ran == [0, 1, 2, 3, 4, 5] and state.queued == [] and state.submissions == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:303-314
  run executeInSerialTest = initWith(1)
    .then(4.reps(_ => execute(false, Accepted)))
    .then(4.reps(_ => sweep(Accepted)))
    .expect(invariant and state.ran == [0, 1, 2, 3] and state.queued == [] and state.submissions == 4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:316-340
  run relinquishWhenSuspendedTest = initWith(4)
    .then(suspend)
    .then(2.reps(_ => execute(false, Accepted)))
    .then(execute(true, Accepted))
    .then(execute(false, Accepted))
    .then(resume(Accepted))
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [0, 1, 2])
    .then(resume(Accepted))
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [0, 1, 2, 3] and state.queued == [] and state.submissions == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-91
  run suspendBeforeSweepTest = initWith(2)
    .then(execute(false, Accepted))
    .then(suspend)
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [])
    .then(resume(Accepted))
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [0] and state.submissions == 2)

  // `isTold` and the queue show that the failure comes after the task and On.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:93-96
  run rejectedExecuteStaysOnTest = initWith(1)
    .then(execute(false, Rejected))
    .expect(invariant and state.answer == Rejected and state.isOn and state.queued.length() == 1)
    .then(execute(false, Accepted))
    .then(suspend)
    .then(resume(Accepted))
    .expect(invariant and state.isOn and state.queued.length() == 2 and state.submissions == 1 and state.ran == [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:60-70
  run rejectedResumeStaysOnTest = initWith(1)
    .then(suspend)
    .then(execute(false, Accepted))
    .then(resume(Rejected))
    .expect(invariant and state.answer == Rejected and state.isOn and not(state.isSuspended) and state.pending == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:78-93
  run rejectedResubmissionIsLeftToTheContextTest = initWith(1)
    .then(2.reps(_ => execute(false, Accepted)))
    .then(sweep(Rejected))
    .expect(invariant and state.report == Rejected and state.isOn and state.ran == [0] and state.queued.length() == 1)

  // fraktor-added: a context that keeps the sweep runs it once it has a thread.
  run sweepWithoutThreadRunsLaterTest = initWith(1)
    .then(execute(false, WithoutThread))
    .expect(invariant and state.answer == WithoutThread and state.isOn and state.queued.length() == 1)
    .then(execute(false, Accepted))
    .then(sweep(WithoutThread))
    .expect(invariant and state.report == WithoutThread and state.ran == [0] and state.isOn)
    .then(sweep(Accepted))
    .expect(invariant and state.ran == [0, 1] and not(state.isOn))

  // fraktor-added: the negative control breaks the contract.
  run mutantSweepIgnoresThroughputTest = initWith(1).then(2.reps(_ => execute(false, Accepted)))
    .then(mutantSweepIgnoresThroughput).expect(not(sweepWithinThroughput))

  // fraktor-added: the negative control breaks the contract.
  run mutantSweepRunsWhileSuspendedTest = initWith(2).then(execute(true, Accepted)).then(execute(false, Accepted))
    .then(mutantSweepRunsWhileSuspended).expect(not(suspensionEndsSweep))

  // fraktor-added: the negative control breaks the contract.
  run mutantSweepDoesNotResubmitTest = initWith(1).then(2.reps(_ => execute(false, Accepted)))
    .then(mutantSweepDoesNotResubmit).expect(not(noTaskLeftBehind))

  // fraktor-added: the negative control breaks the contract.
  run mutantRejectionClearsOnTest = initWith(1)
    .then(mutantRejectionClearsOn).expect(not(serialSweeps))

  // fraktor-added: the negative control breaks the contract.
  run mutantRejectionDropsTheTaskTest = initWith(1)
    .then(mutantRejectionDropsTheTask).expect(not(keepsEveryTask))

  // fraktor-added: the negative control breaks the contract.
  run mutantRejectionIsHiddenTest = initWith(1)
    .then(mutantRejectionIsHidden).expect(not(aLostSweepIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantSweepRejectionIsHiddenTest = initWith(1).then(2.reps(_ => execute(false, Accepted)))
    .then(mutantSweepRejectionIsHidden).expect(not(aLostSweepIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptSweepIsLostTest = initWith(1)
    .then(mutantKeptSweepIsLost).expect(not(serialSweeps))
}
