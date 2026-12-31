// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a request wakes the thread of a selector, which sleeps while it waits for its sockets.
//
// A request puts a command into the queue and wakes the thread once. The thread takes all commands at once, and
// from then on the next request wakes it again. A host may refuse a wake. The next request then tries again, and
// the end of the selector lets go of the waker, which wakes the thread as well.
//
// The selector has one socket. Every step ends when the thread rests: it sleeps, it has ended, or it tells of a
// command and the receiver holds it. Requests, registrations and closes all enter the queue in the same way
// (`Inbox::push`), so the model has one kind of command.
//
// The replay plays the walks on the real thread, `SelectorLoop::run`, with sockets of the Unix domain only
// (`crates/actor/adaptor-std/src/io/selector/selector_wake_mbt_test.rs`). A wait ends after 10 seconds at the
// latest (`SelectionHandler.scala:90`), which also ends the sleep after a lost wake. The model leaves that out,
// and the replay gives each step less time, so that such an end is not taken for a wake.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:151-311
// spec: no counterpart.
// Differences: none.
module std_io_selector_wake_impl {
  import std_io_selector_rules as contract from "../boundary/std_io_selector_boundary"

  // fraktor-added: the commands that wait in the model.
  pure val MAX_QUEUED = 3

  // fraktor-added: the commands after which the longer walks may end.
  pure val LONG_WALK = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:161-198
  type Thread = Asleep | Telling | Ended

  // fraktor-added: one record for the queue, the thread and the contract. `taken` counts the commands that the
  // thread has taken and not told of yet. `isWakeLost` says that the host refused the last wake.
  type State = {
    thread: Thread,
    queued: int,
    taken: int,
    isWoken: bool,
    isWakeLost: bool,
    isClosing: bool,
    accepted: int,
    told: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:156-157
  pure val initial: State = {
    thread: Asleep,
    queued: 0,
    taken: 0,
    isWoken: false,
    isWakeLost: false,
    isClosing: false,
    accepted: 0,
    told: 0,
    seen: { registered: 1, closed: 0, sockets: 1, waiting: 0, isRunning: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:293-294
  pure def pushed(s: State): State = { ...s, queued: s.queued + 1, accepted: s.accepted + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:295-296
  pure def woken(s: State): State = if (s.isWoken) s else { ...s, isWoken: true, isWakeLost: false }

  // fraktor-added: the thread tells of the next command that it has taken.
  pure def tells(s: State): State = { ...s, thread: Telling, taken: s.taken - 1, told: s.told + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  pure def ended(s: State): State = {
    ...s,
    thread: Ended,
    seen: { ...s.seen, closed: s.seen.closed + s.seen.sockets, sockets: 0, isRunning: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:191
  pure def drained(s: State): State = {
    val emptied = { ...s, taken: s.queued, queued: 0, isWoken: false, isWakeLost: false }
    if (emptied.taken > 0) tells(emptied)
    else if (emptied.isClosing) ended(emptied)
    else { ...emptied, thread: Asleep }
  }

  // fraktor-added: whether the wait of the thread ends. A waker that is let go of ends it as a wake does.
  pure def isRoused(s: State): bool = s.isWoken or s.isClosing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163
  pure def rested(s: State): State = if (s.thread == Asleep and isRoused(s)) drained(s) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:194-198
  pure def released(s: State): State =
    if (s.taken > 0) tells(s) else if (isRoused(s)) drained(s) else { ...s, thread: Asleep }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:156-201
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:293-297
  action wakeSleeper: bool = all {
    state.thread == Asleep,
    state.queued == 0,
    state' = rested(woken(pushed(state))),
  }

  // fraktor-added: the wake before was lost. This request wakes the thread for both commands.
  action retryWake: bool = all {
    state.thread == Asleep,
    state.queued > 0,
    state' = rested(woken(pushed(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:293-297
  action wakeBusy: bool = all {
    state.thread == Telling,
    not(isRoused(state)),
    state.queued < MAX_QUEUED,
    state' = woken(pushed(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:295
  action coalesce: bool = all {
    state.isWoken,
    not(state.isClosing),
    state.queued < MAX_QUEUED,
    state' = pushed(state),
  }

  // fraktor-added: the host refuses the wake, so the thread goes on as if nobody had asked.
  action loseWake: bool = all {
    not(isRoused(state)),
    state.queued < MAX_QUEUED,
    state' = { ...pushed(state), isWakeLost: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:191-198
  action goOn: bool = all {
    state.thread == Telling,
    state' = released(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  action shutDown: bool = all {
    not(state.isClosing),
    state' = rested(woken({ ...state, isClosing: true })),
  }

  // fraktor-added: the host refuses the last wake, and the thread ends all the same.
  action shutDownAndLoseWake: bool = all {
    not(isRoused(state)),
    state' = rested({ ...state, isClosing: true, isWakeLost: true }),
  }

  // fraktor-added: a selector that ends takes no command.
  action refuse: bool = all {
    state.isClosing,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    wakeSleeper,
    retryWake,
    wakeBusy,
    coalesce,
    loseWake,
    goOn,
    shutDown,
    shutDownAndLoseWake,
    refuse,
  }

  // fraktor-added: the walks in which the thread works for long. They end late.
  action workingStep: bool = any {
    wakeSleeper,
    retryWake,
    wakeBusy,
    coalesce,
    loseWake,
    goOn,
    all { state.accepted > LONG_WALK, shutDown },
    all { state.accepted > LONG_WALK, shutDownAndLoseWake },
    refuse,
  }

  // fraktor-added: negative control, a refused wake that counts as a wake. No later request would try again.
  action mutantForgetFailure: bool = all {
    not(isRoused(state)),
    state.queued < MAX_QUEUED,
    state' = { ...pushed(state), isWoken: true, isWakeLost: true },
  }

  // fraktor-added: negative control, a request after a lost wake that wakes nobody.
  action mutantNoRetry: bool = all {
    state.thread == Asleep,
    state.accepted == 1,
    state.queued == 1,
    state' = pushed(state),
  }

  // fraktor-added: negative control, a thread that takes the commands and still counts as woken.
  action mutantNoRearm: bool = all {
    state.thread == Asleep,
    state.queued == 0,
    state' = { ...rested(woken(pushed(state))), isWoken: true },
  }

  // fraktor-added: negative control, a second wake for a thread that is woken already. The host refuses it.
  action mutantWakeAgain: bool = all {
    state.isWoken,
    not(state.isClosing),
    state.queued < MAX_QUEUED,
    state' = { ...pushed(state), isWoken: false, isWakeLost: true },
  }

  // fraktor-added: negative control, a thread that sleeps although it was woken while it was busy.
  action mutantSleepOnWake: bool = all {
    state.thread == Telling,
    state.isWoken,
    not(state.isClosing),
    state.accepted == 2,
    state.told == 1,
    state' = { ...state, thread: Asleep, isWoken: false },
  }

  // fraktor-added: negative control, an end of the selector that does not wake its thread.
  action mutantSleepOnShutDown: bool = all {
    state.thread == Asleep,
    state.queued == 0,
    state' = { ...state, isClosing: true },
  }

  // fraktor-added: negative control, a selector that keeps its waker, so that a lost wake keeps the thread asleep.
  action mutantKeepWaker: bool = all {
    state.thread == Asleep,
    state.queued == 0,
    state' = { ...state, isClosing: true, isWakeLost: true },
  }

  // fraktor-added: negative control, a thread that ends before it has run the last command.
  action mutantEndTooSoon: bool = all {
    state.thread == Telling,
    state.isClosing,
    state.taken == 0,
    state.accepted == 2,
    state.told == 1,
    state' = ended({ ...state, queued: 0, isWoken: false }),
  }

  // fraktor-added: the step of a negative control.
  action mutantStepForgetFailure: bool = any { workingStep, mutantForgetFailure }

  // fraktor-added: the step of a negative control.
  action mutantStepNoRetry: bool = any { workingStep, mutantNoRetry }

  // fraktor-added: the step of a negative control.
  action mutantStepNoRearm: bool = any { workingStep, mutantNoRearm }

  // fraktor-added: the step of a negative control.
  action mutantStepWakeAgain: bool = any { workingStep, mutantWakeAgain }

  // fraktor-added: the step of a negative control.
  action mutantStepSleepOnWake: bool = any { workingStep, mutantSleepOnWake }

  // fraktor-added: the step of a negative control.
  action mutantStepSleepOnShutDown: bool = any { step, mutantSleepOnShutDown }

  // fraktor-added: the step of a negative control.
  action mutantStepKeepWaker: bool = any { step, mutantKeepWaker }

  // fraktor-added: the step of a negative control. The end comes while the last command is in the queue.
  action mutantStepEndTooSoon: bool = any { wakeSleeper, wakeBusy, shutDown, refuse, mutantEndTooSoon }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:293-294
  val everyCommandIsRun: bool = and {
    state.accepted == state.told + state.taken + state.queued,
    state.thread == Ended implies state.accepted == state.told,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:295-296
  val aCommandWaitsOnlyForALostWake: bool =
    state.queued > 0 implies (isRoused(state) or state.isWakeLost)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:163-191
  val nobodySleepsThroughAWake: bool = state.thread == Asleep implies not(isRoused(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:191
  val aWakeStandsForAQueue: bool = state.isWoken implies (state.queued > 0 or state.isClosing)

  // fraktor-added: a refused wake never counts as one, so the next request tries again.
  val aLostWakeIsNoWake: bool = not(state.isWoken and state.isWakeLost)

  // fraktor-added: every rule of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    everyCommandIsRun,
    aCommandWaitsOnlyForALostWake,
    nobodySleepsThroughAWake,
    aWakeStandsForAQueue,
    aLostWakeIsNoWake,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:293-297
  run aBusyThreadIsWokenOnceTest = init.then(wakeSleeper)
    .expect(state.thread == Telling and not(state.isWoken) and invariant)
    .then(wakeBusy).expect(state.isWoken and state.queued == 1 and invariant)
    .then(coalesce).expect(state.isWoken and state.queued == 2 and invariant)
    .then(goOn).expect(state.told == 2 and state.queued == 0 and not(state.isWoken) and invariant)
    .then(goOn).then(goOn).expect(state.thread == Asleep and state.told == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:191
  run aThreadIsWokenAgainTest = init.then(wakeSleeper).then(goOn)
    .expect(state.thread == Asleep and invariant)
    .then(wakeSleeper).expect(state.thread == Telling and state.told == 2 and invariant)

  // fraktor-added: the request after a lost wake wakes the thread for both commands.
  run aLostWakeIsTriedAgainTest = init.then(loseWake)
    .expect(state.thread == Asleep and state.queued == 1 and invariant)
    .then(retryWake).expect(state.thread == Telling and state.queued == 0 and invariant)
    .then(goOn).then(goOn).expect(state.thread == Asleep and state.told == 2 and invariant)

  // fraktor-added: a thread that was busy when the wake was lost sleeps with the command in the queue.
  run aBusyThreadHearsNothingOfALostWakeTest = init.then(wakeSleeper).then(loseWake).then(goOn)
    .expect(state.thread == Asleep and state.queued == 1 and invariant)
    .then(retryWake).expect(state.thread == Telling and state.queued == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:225-238
  run theEndWakesTheThreadTest = init.then(shutDown).expect(state.thread == Ended and invariant)
    .then(refuse).expect(state.accepted == 0 and invariant)

  // fraktor-added: the end runs what a lost wake has left, although its own wake is lost too.
  run theEndRunsWhatALostWakeHasLeftTest = init.then(loseWake).then(shutDownAndLoseWake)
    .expect(state.thread == Telling and state.told == 1 and invariant)
    .then(goOn).expect(state.thread == Ended and state.accepted == 1 and invariant)

  // fraktor-added: a negative control breaks the invariant.
  run mutantForgetFailureTest = init.then(mutantForgetFailure)
    .expect(not(aLostWakeIsNoWake) and not(nobodySleepsThroughAWake))

  // fraktor-added: a negative control breaks the invariant.
  run mutantNoRearmTest = init.then(mutantNoRearm).expect(not(aWakeStandsForAQueue))

  // fraktor-added: a negative control breaks the invariant.
  run mutantSleepOnWakeTest = init.then(wakeSleeper).then(wakeBusy).then(mutantSleepOnWake)
    .expect(not(aCommandWaitsOnlyForALostWake))

  // fraktor-added: a negative control breaks the invariant.
  run mutantSleepOnShutDownTest = init.then(mutantSleepOnShutDown).expect(not(nobodySleepsThroughAWake))

  // fraktor-added: a negative control breaks the invariant.
  run mutantKeepWakerTest = init.then(mutantKeepWaker).expect(not(nobodySleepsThroughAWake))

  // fraktor-added: a negative control breaks the invariant.
  run mutantEndTooSoonTest = init.then(wakeSleeper).then(wakeBusy).then(shutDown).then(mutantEndTooSoon)
    .expect(not(everyCommandIsRun))
}
