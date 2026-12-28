// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What is left of the timers of an actor when the scheduler refuses to start one (#3040). The
// timers of a classic and of a typed actor keep the same contract.
//
// - The timer that the key named before is cancelled first, and its message never comes.
// - A refusal comes back to the actor that asked. The key then names no timer.
// - The timers of the other keys stay.
// - The actor may handle the refusal, and nobody else hears of it. If it passes it on, that is a
//   failure of the actor like any other: its supervisor hears the same refusal and decides. A
//   resume keeps the timers that are left, and a restart cancels them.
//
// The actor has two keys. The scheduler refuses a period of zero and a delay that is too long. It
// also refuses every timer once it is shut down, but no actor is left then to start one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-190, actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:70-159, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:127-150, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:181-186, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-253, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:139-181, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-347, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:567-585, actor/src/main/scala/org/apache/pekko/actor/Timers.scala:40-49
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:131-150, actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala:225-259, actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:480-487, actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:704-760
// Differences: none.
module timer_start_refusal_contract {
  // fraktor-added: a bound on the steps of one walk.
  pure val MOST: int = 6

  // The start of a single timer. It also stands for a step that starts no timer.
  // fraktor-added: a default for `asked`.
  pure val NO_START: Start = { key: First, mode: Single, answer: Accepted, passesOn: false }

  // The starts that the scheduler accepts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:97-110
  pure val ACCEPTED: Set[Start] =
    tuples(Set(First, Second), Set(Single, FixedDelay, FixedDelayWithInitial, FixedRate, FixedRateWithInitial))
      .map(((key, mode)) => { key: key, mode: mode, answer: Accepted, passesOn: false })

  // The starts that the scheduler refuses. A single timer has no period, so it can only be too long.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:127-150
  pure val REFUSED: Set[Start] =
    tuples(ACCEPTED, Set(InvalidPeriod, DelayTooLong), Set(true, false))
      .filter(((start, answer, _)) => start.mode != Single or answer == DelayTooLong)
      .map(((start, answer, passesOn)) => { ...start, answer: answer, passesOn: passesOn })

  // fraktor-added: a repeating timer of the other key.
  pure val REPEATING: Start = { ...NO_START, key: Second, mode: FixedRateWithInitial }

  // fraktor-added: a refusal that the actor handles.
  pure val HANDLED: Start = { ...NO_START, mode: FixedDelay, answer: InvalidPeriod }

  // fraktor-added: a refusal that the actor passes on.
  pure val PASSED_ON: Start = { ...NO_START, answer: DelayTooLong, passesOn: true }

  // fraktor-added: two keys are enough to tell the timer of a key from the others.
  type Key = First | Second

  // The five ways to start a timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:97-110
  type Mode = Single | FixedDelay | FixedDelayWithInitial | FixedRate | FixedRateWithInitial

  // What the scheduler says to a timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-253
  type Answer = Accepted | InvalidPeriod | DelayTooLong

  // `message` is the number of the step that started the timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:34
  type Timer = Idle | Running({ message: int, repeats: bool })

  // Whether the actor passes a refusal on is fixed with the start.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112
  type Start = { key: Key, mode: Mode, answer: Answer, passesOn: bool }

  // How the supervisor decides on a failure. `Unborn` is before the actor starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  type Supervisor = Unborn | Resumes | Restarts

  // `before` is the timer of the other key before the last step, `returned` is what the last start
  // returned, `cause` is the refusal that the supervisor heard in the last step, `heard` is what
  // the timers of the actor sent it in the last step, and `gone` is what must never come.
  // fraktor-added: one record for the actor and its last step.
  type State = {
    supervisor: Supervisor, first: Timer, second: Timer, before: Timer, asked: Start,
    returned: Answer, cause: Answer, restarts: int, heard: Set[int], gone: Set[int], steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor does not exist yet.
  pure val initial: State = {
    supervisor: Unborn, first: Idle, second: Idle, before: Idle, asked: NO_START,
    returned: Accepted, cause: Accepted, restarts: 0, heard: Set(), gone: Set(), steps: 0,
  }

  // fraktor-added: the other key.
  pure def other(key: Key): Key = if (key == First) Second else First

  // fraktor-added: the timer that a key names.
  pure def timerOf(s: State, key: Key): Timer = if (key == First) s.first else s.second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-137
  pure def withTimer(s: State, key: Key, timer: Timer): State =
    if (key == First) { ...s, first: timer } else { ...s, second: timer }

  // fraktor-added: the message that a timer still has to send.
  pure def messagesOf(timer: Timer): Set[int] = match timer {
    | Idle => Set()
    | Running(running) => Set(running.message)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:125-137
  pure def newTimer(s: State, start: Start): Timer =
    Running({ message: s.steps, repeats: start.mode != Single })

  // A step of a running actor that starts no timer.
  // fraktor-added: what the last step left is taken away.
  pure def quiet(s: State): State = {
    ...s, before: Idle, asked: NO_START, returned: Accepted, cause: Accepted, heard: Set(), steps: s.steps + 1,
  }

  // The old timer is cancelled before the scheduler answers.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  pure def accepted(s: State, start: Start): State = {
    ...withTimer(quiet(s), start.key, newTimer(s, start)),
    before: timerOf(s, other(start.key)), asked: start,
    gone: s.gone.union(messagesOf(timerOf(s, start.key))),
  }

  // The refusal leaves `startTimer` before the new timer is added.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  pure def returnedTo(s: State, start: Start): State = {
    ...withTimer(quiet(s), start.key, Idle),
    before: timerOf(s, other(start.key)), asked: start, returned: start.answer,
    gone: s.gone.union(messagesOf(timerOf(s, start.key))).union(Set(s.steps)),
  }

  // The supervisor decides on a refusal that the actor passed on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-347
  pure def refused(s: State, start: Start): State = {
    pure val after = returnedTo(s, start)
    if (not(start.passesOn)) after
    else if (s.supervisor == Resumes) { ...after, cause: start.answer }
    else {
      ...after, cause: start.answer, first: Idle, second: Idle, restarts: s.restarts + 1,
      gone: after.gone.union(messagesOf(s.first)).union(messagesOf(s.second)),
    }
  }

  // A single timer is gone once its message is handed over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:173-177
  pure def due(timer: Timer): Timer = match timer {
    | Idle => Idle
    | Running(running) => if (running.repeats) timer else Idle
  }

  // fraktor-added: the actor does not exist yet.
  action init: bool = state' = initial

  // fraktor-added: a named run picks the decision of the supervisor.
  action spawnUnder(supervisor: Supervisor): bool = all {
    state.supervisor == Unborn,
    state' = { ...state, supervisor: supervisor, steps: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  action spawn: bool = {
    nondet supervisor = Set(Resumes, Restarts).oneOf()
    spawnUnder(supervisor)
  }

  // fraktor-added: the actor takes a step.
  action take(after: State): bool = all {
    state.supervisor != Unborn,
    state.steps < MOST,
    state' = after,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action accept: bool = {
    nondet start = ACCEPTED.oneOf()
    take(accepted(state, start))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action refuse: bool = {
    nondet start = REFUSED.oneOf()
    take(refused(state, start))
  }

  // Enough time passes for every timer to send its message at least once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-190
  action elapse: bool = take({
    ...quiet(state), first: due(state.first), second: due(state.second),
    heard: messagesOf(state.first).union(messagesOf(state.second)),
  })

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.steps >= MOST, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { spawn, accept, refuse, elapse, rest }

  // fraktor-added: negative control, a refused start leaves the timer that the key named before.
  action mutantOldTimerStays: bool = {
    nondet start = REFUSED.filter(start => not(start.passesOn)).oneOf()
    all {
      timerOf(state, start.key) != Idle,
      take(withTimer(refused(state, start), start.key, timerOf(state, start.key))),
    }
  }

  // fraktor-added: negative control, a refused start adds the new timer.
  action mutantNewTimerIsAdded: bool = {
    nondet start = REFUSED.filter(start => not(start.passesOn)).oneOf()
    take(withTimer(refused(state, start), start.key, newTimer(state, start)))
  }

  // fraktor-added: negative control, a refused start cancels the timer of the other key.
  action mutantOtherTimerIsCancelled: bool = {
    nondet start = REFUSED.filter(start => not(start.passesOn)).oneOf()
    all {
      timerOf(state, other(start.key)) != Idle,
      take(withTimer(refused(state, start), other(start.key), Idle)),
    }
  }

  // fraktor-added: negative control, the actor is told that a refused timer has started.
  action mutantRefusalIsHidden: bool = {
    nondet start = REFUSED.filter(start => not(start.passesOn)).oneOf()
    take({ ...refused(state, start), returned: Accepted })
  }

  // fraktor-added: negative control, the supervisor does not hear the refusal that the actor passed on.
  action mutantSupervisorHearsNothing: bool = {
    nondet start = REFUSED.filter(start => start.passesOn).oneOf()
    take({ ...refused(state, start), cause: Accepted })
  }

  // fraktor-added: the walks that `mutantOldTimerStays` is in.
  action mutantStepOldTimerStays: bool = any { step, mutantOldTimerStays }

  // fraktor-added: the walks that `mutantNewTimerIsAdded` is in.
  action mutantStepNewTimerIsAdded: bool = any { step, mutantNewTimerIsAdded }

  // fraktor-added: the walks that `mutantOtherTimerIsCancelled` is in.
  action mutantStepOtherTimerIsCancelled: bool = any { step, mutantOtherTimerIsCancelled }

  // fraktor-added: the walks that `mutantRefusalIsHidden` is in.
  action mutantStepRefusalIsHidden: bool = any { step, mutantRefusalIsHidden }

  // fraktor-added: the walks that `mutantSupervisorHearsNothing` is in.
  action mutantStepSupervisorHearsNothing: bool = any { step, mutantSupervisorHearsNothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  val aRefusedKeyNamesNoTimer: bool =
    state.asked.answer != Accepted implies timerOf(state, state.asked.key) == Idle

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  val theOtherTimerStays: bool =
    (state.asked.answer != Accepted and (not(state.asked.passesOn) or state.supervisor == Resumes))
      implies timerOf(state, other(state.asked.key)) == state.before

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-253
  val theActorIsToldTheRefusal: bool = state.returned == state.asked.answer

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  val theSupervisorHearsWhatIsPassedOn: bool =
    state.cause == (if (state.asked.passesOn) state.asked.answer else Accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-347
  val aRestartCancelsEveryTimer: bool =
    (state.asked.passesOn and state.supervisor == Restarts) implies (state.first == Idle and state.second == Idle)

  // Neither a cancelled nor a refused timer sends its message, and none is about to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-190
  val whatIsGoneNeverComes: bool =
    state.gone.intersect(state.heard.union(messagesOf(state.first)).union(messagesOf(state.second))) == Set()

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    aRefusedKeyNamesNoTimer,
    theOtherTimerStays,
    theActorIsToldTheRefusal,
    theSupervisorHearsWhatIsPassedOn,
    aRestartCancelsEveryTimer,
    whatIsGoneNeverComes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  run aHandledRefusalKeepsTheOtherTimerTest = init
    .then(spawnUnder(Restarts))
    .then(take(accepted(state, NO_START)))
    .then(take(accepted(state, REPEATING)))
    .then(take(refused(state, HANDLED)))
    .expect(and {
      state.first == Idle,
      state.returned == InvalidPeriod,
      state.cause == Accepted,
      state.restarts == 0,
      invariant,
    })
    .then(elapse).expect(state.heard == Set(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  run aResumeKeepsTheOtherTimerTest = init
    .then(spawnUnder(Resumes))
    .then(take(accepted(state, REPEATING)))
    .then(take(refused(state, PASSED_ON)))
    .expect(state.cause == DelayTooLong and state.restarts == 0 and state.second != Idle and invariant)
    .then(elapse).expect(state.heard == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-347
  run aRestartCancelsTheOtherTimerTest = init
    .then(spawnUnder(Restarts))
    .then(take(accepted(state, REPEATING)))
    .then(take(refused(state, PASSED_ON)))
    .expect(state.cause == DelayTooLong and state.restarts == 1 and state.second == Idle and invariant)
    .then(elapse).expect(state.heard == Set() and invariant)

  // fraktor-added: `mutantOldTimerStays` breaks the contract.
  run mutantOldTimerStaysTest = init.then(spawnUnder(Resumes))
    .then(take(accepted(state, NO_START))).then(take(accepted(state, REPEATING)))
    .then(mutantOldTimerStays)
    .expect(not(aRefusedKeyNamesNoTimer) and not(whatIsGoneNeverComes) and not(invariant))

  // fraktor-added: `mutantNewTimerIsAdded` breaks the contract.
  run mutantNewTimerIsAddedTest = init.then(spawnUnder(Resumes))
    .then(mutantNewTimerIsAdded)
    .expect(not(aRefusedKeyNamesNoTimer) and not(whatIsGoneNeverComes) and not(invariant))

  // fraktor-added: `mutantOtherTimerIsCancelled` breaks the contract.
  run mutantOtherTimerIsCancelledTest = init.then(spawnUnder(Resumes))
    .then(take(accepted(state, NO_START))).then(take(accepted(state, REPEATING)))
    .then(mutantOtherTimerIsCancelled).expect(not(theOtherTimerStays) and not(invariant))

  // fraktor-added: `mutantRefusalIsHidden` breaks the contract.
  run mutantRefusalIsHiddenTest = init.then(spawnUnder(Resumes))
    .then(mutantRefusalIsHidden).expect(not(theActorIsToldTheRefusal) and not(invariant))

  // fraktor-added: `mutantSupervisorHearsNothing` breaks the contract.
  run mutantSupervisorHearsNothingTest = init.then(spawnUnder(Resumes))
    .then(mutantSupervisorHearsNothing).expect(not(theSupervisorHearsWhatIsPassedOn) and not(invariant))
}
