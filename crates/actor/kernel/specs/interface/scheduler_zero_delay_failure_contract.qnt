// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A task without a delay whose executor fails to take it.
//
// - A schedule call without a delay hands its task to `execute` in the call, and never puts it on the
//   wheel. So a failure of `execute` leaves the call, and the caller has no `Cancellable`. Nobody
//   reports the failure, because the caller has it.
// - An executor that rejects the task never runs it. An executor that takes the task and has no thread
//   for it (the `OutOfMemoryError` of a thread's start) may run it later.
// - The first round of a repeating task goes the same way. A first round that the executor kept books
//   the next one when it runs, though the call that scheduled it failed.
// - A closed scheduler refuses the call before it asks the executor.
//
// One walk schedules one task. Failures of a round that comes from the wheel are outside the model.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-240, actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:81-104
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:222-253
// Differences: none.
module scheduler_zero_delay_failure_contract {
  // fraktor-added: bound of the runs in one walk of the model.
  pure val MAX_RUNS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:70-93
  type Entry = Once | FixedDelay | FixedRate

  // What the executor does with the task of the call.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:226
  type Answer = Accepted | Rejected | WithoutThread

  // What the schedule call gives its caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  type Outcome = NotCalled | Scheduled | TaskRefused | TaskKept | ShutDown

  // `isHeld` says that the executor has a run of the task to do, `isBooked` that a round waits on the
  // wheel. `submissions` counts the `execute` calls and `reports` the `reportFailure` calls. `given` is
  // a ghost.
  // fraktor-added: one record for what the caller and the executor can see.
  type State = {
    entry: Entry, given: Answer, outcome: Outcome, isHeld: bool, isBooked: bool, isClosed: bool,
    runs: int, submissions: int, reports: int
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a scheduler before its one call.
  pure def created(entry: Entry): State = {
    entry: entry, given: Accepted, outcome: NotCalled, isHeld: false, isBooked: false, isClosed: false,
    runs: 0, submissions: 0, reports: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:226-227
  pure def outcomeOf(given: Answer): Outcome = match given {
    | Accepted => Scheduled
    | Rejected => TaskRefused
    | WithoutThread => TaskKept
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  pure def scheduled(s: State, given: Answer): State =
    if (s.isClosed) { ...s, outcome: ShutDown }
    else {
      ...s, given: given, outcome: outcomeOf(given), isHeld: given != Rejected, submissions: s.submissions + 1,
    }

  // A repeating task books its next round behind its run, unless the scheduler is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:87-97
  pure def ran(s: State): State =
    { ...s, isHeld: false, isBooked: s.entry != Once and not(s.isClosed), runs: s.runs + 1 }

  // fraktor-added: starts the model with a given way to schedule.
  action initWith(entry: Entry): bool = state' = created(entry)

  // fraktor-added: any of the three ways to schedule.
  action init: bool = {
    nondet entry = Set(Once, FixedDelay, FixedRate).oneOf()
    initWith(entry)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  action schedule(given: Answer): bool = all {
    state.outcome == NotCalled,
    state.isClosed implies given == Accepted,
    state' = scheduled(state, given),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:87-97
  action runHeld: bool = all { state.isHeld, state.runs < MAX_RUNS, state' = ran(state) }

  // More than a period goes by. Only a booked round leaves the wheel, and the executor takes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413
  action passTime: bool = state' =
    if (state.isBooked) { ...state, isHeld: true, isBooked: false, submissions: state.submissions + 1 } else state

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210
  action close: bool = all { not(state.isClosed), state' = { ...state, isClosed: true, isBooked: false } }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet given = Set(Accepted, Rejected, WithoutThread).oneOf()
    any { schedule(given), runHeld, passTime, close }
  }

  // fraktor-added: a mutant ends a call that the executor is asked in with another state.
  action mutantCall(after: State): bool = all { state.outcome == NotCalled, not(state.isClosed), state' = after }

  // fraktor-added: negative control, a rejection that looks like a scheduled task.
  action mutantRefusalIsHidden: bool = mutantCall({ ...scheduled(state, Rejected), outcome: Scheduled })

  // fraktor-added: negative control, a rejection that says that the task may still run.
  action mutantRefusalCountsAsKept: bool = mutantCall({ ...scheduled(state, Rejected), outcome: TaskKept })

  // fraktor-added: negative control, a kept task that the caller takes for a rejected one.
  action mutantKeptCountsAsRefused: bool = mutantCall({ ...scheduled(state, WithoutThread), outcome: TaskRefused })

  // fraktor-added: negative control, a kept task that never runs.
  action mutantKeptTaskIsDropped: bool = mutantCall({ ...scheduled(state, WithoutThread), isHeld: false })

  // fraktor-added: negative control, a failure that the executor hears of as well.
  action mutantFailureIsReported: bool = mutantCall({ ...scheduled(state, Rejected), reports: state.reports + 1 })

  // fraktor-added: negative control, a refused task that the wheel tries again.
  action mutantRefusedTaskIsBooked: bool = mutantCall({ ...scheduled(state, Rejected), isBooked: true })

  // fraktor-added: negative control, a repeating task that ends with its kept first round.
  action mutantKeptRepeatingTaskEnds: bool = all {
    state.isHeld,
    state.outcome == TaskKept,
    state.runs == 0,
    ran(state).isBooked,
    state' = { ...ran(state), isBooked: false },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRefusalIsHidden: bool = any { step, mutantRefusalIsHidden }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRefusalCountsAsKept: bool = any { step, mutantRefusalCountsAsKept }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptCountsAsRefused: bool = any { step, mutantKeptCountsAsRefused }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptTaskIsDropped: bool = any { step, mutantKeptTaskIsDropped }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepFailureIsReported: bool = any { step, mutantFailureIsReported }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRefusedTaskIsBooked: bool = any { step, mutantRefusedTaskIsBooked }

  // fraktor-added: the walks that a negative control is in. Every task is kept, and only the mutant runs
  // it, so that time passes behind it.
  action mutantStepKeptRepeatingTaskEnds: bool = {
    nondet given = Set(WithoutThread).oneOf()
    any { schedule(given), passTime, mutantKeptRepeatingTaskEnds }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:224-227
  val theCallerIsTold: bool = and {
    state.submissions > 0 implies state.outcome == outcomeOf(state.given),
    state.submissions == 0 implies state.outcome.in(Set(NotCalled, ShutDown)),
  }

  // Every task that the executor took is run once, or waits there. A rejected one is gone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:226
  val everySubmissionRunsOnce: bool = state.submissions ==
    state.runs + (if (state.isHeld) 1 else 0) + (if (state.given == Rejected) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  val aRefusedTaskIsOver: bool = state.given == Rejected implies
    state.runs == 0 and not(state.isHeld) and not(state.isBooked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:87-97
  val aRepeatingTaskGoesOn: bool = (state.runs > 0 and state.entry != Once and not(state.isClosed)) implies
    (state.isHeld or state.isBooked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:181-185
  val onceIsNotRepeated: bool = state.entry == Once implies (state.runs <= 1 and not(state.isBooked))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  val nobodyElseIsTold: bool = state.reports == 0

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    theCallerIsTold,
    everySubmissionRunsOnce,
    aRefusedTaskIsOver,
    aRepeatingTaskGoesOn,
    onceIsNotRepeated,
    nobodyElseIsTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:222-253
  run repeatsFromAZeroInitialDelayTest = initWith(FixedDelay)
    .then(schedule(Accepted))
    .then(runHeld)
    .then(passTime)
    .then(runHeld)
    .expect(invariant and state.outcome == Scheduled and state.runs == 2 and state.isBooked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-227
  run aRefusedTaskNeverRunsTest = initWith(FixedRate)
    .then(schedule(Rejected))
    .then(passTime)
    .expect(invariant and state.outcome == TaskRefused and state.runs == 0 and state.submissions == 1)

  // fraktor-added: an executor that keeps the task runs it once it has a thread.
  run aKeptTaskRunsLaterTest = initWith(Once)
    .then(schedule(WithoutThread))
    .expect(invariant and state.outcome == TaskKept and state.runs == 0)
    .then(runHeld)
    .then(passTime)
    .expect(invariant and state.runs == 1 and state.submissions == 1)

  // fraktor-added: a kept first round starts the repetition.
  run aKeptRepeatingTaskGoesOnTest = initWith(FixedRate)
    .then(schedule(WithoutThread))
    .then(runHeld)
    .then(passTime)
    .then(runHeld)
    .expect(invariant and state.outcome == TaskKept and state.runs == 2 and state.submissions == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:225
  run aClosedSchedulerAsksNoExecutorTest = initWith(Once)
    .then(close)
    .then(schedule(Accepted))
    .expect(invariant and state.outcome == ShutDown and state.submissions == 0)

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalIsHiddenTest = initWith(Once).then(mutantRefusalIsHidden).expect(not(theCallerIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalCountsAsKeptTest = initWith(Once).then(mutantRefusalCountsAsKept).expect(not(theCallerIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptCountsAsRefusedTest = initWith(Once).then(mutantKeptCountsAsRefused).expect(not(theCallerIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptTaskIsDroppedTest = initWith(Once).then(mutantKeptTaskIsDropped).expect(not(everySubmissionRunsOnce))

  // fraktor-added: the negative control breaks the contract.
  run mutantFailureIsReportedTest = initWith(Once).then(mutantFailureIsReported).expect(not(nobodyElseIsTold))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedTaskIsBookedTest = initWith(Once).then(mutantRefusedTaskIsBooked).expect(not(aRefusedTaskIsOver))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptRepeatingTaskEndsTest = initWith(FixedDelay)
    .then(schedule(WithoutThread))
    .then(mutantKeptRepeatingTaskEnds)
    .expect(not(aRepeatingTaskGoesOn))
}
