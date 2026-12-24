// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// The internals of a future that a dispatcher runs to its end, whoever waits for
// it (#2587, stage 1b): `DetachedRun` and the wakers that hold it.
//
// No Pekko spec corresponds to this model. A Scala `Future` runs on its execution
// context from the moment it is made, and a Rust future has to be polled, so the
// polls, the wakes and the hand-over to the dispatcher are only fraktor's. What
// has to come out of them is written from Pekko v2.0.0:
// - `actor/ActorCell.scala:177`: `ActorContext.dispatcher`, the execution context
//   of the work.
// - `persistence/journal/AsyncWriteJournal.scala:80-99`: a plugin actor calls its
//   store in its own delivery, which is the first poll, and goes on with it on
//   `context.dispatcher`.
// - `pattern/CircuitBreaker.scala:804-857`: the call timeout ends the promise of
//   the caller. The body goes on (`waiterGoes`).
// - `dispatch/AbstractDispatcher.scala:58-63, 208-218`: a task runs whatever became
//   of the system (`systemGoes`, #2699), and `TaskInvocation.run` keeps a failure
//   of it from the thread.
// - `dispatch/Dispatcher.scala:103-118`: a dispatcher whose executor refuses a task
//   twice throws into the one that brings it. A step of a Scala `Future` then fails
//   with that exception, and what it held is let go (`wakeRefused`,
//   `pollPendsRefused`; `scala/concurrent/impl/Promise.scala:459-485`, Scala 2.13.17).
//
// Deliberate differences from a Scala `Future`:
// - `wakeRefused`: the failure ends the work, which is dropped, and the one that waits is
//   woken. Scala hands the failure to the executor of each callback.
// - On a dispatcher that runs its tasks on the thread that brings them, the callback of a
//   Scala `Future` runs on the stack of the one that completes it. No step of this work
//   runs on the stack of `wake`, `wakeRefused` or `storeForgets`, because the store may hold
//   a lock there: it goes to the `Detour` of the system (#2684). The model does not tell
//   stacks apart. The system tests of `detached_future_test.rs` do.
// - `turnLost`: an executor may take a poll and drop it without a word. A later wake
//   asks for another one. The callback of a Scala `Future` is then gone for good.
// - `storeForgets`: when nothing can wake the work any more it is dropped, and the
//   one that waits never gets an answer, as with a promise that nobody completes.
//   Its waker is let go then: a garbage collector frees a circle of the promise and
//   the one that waits, and Rust does not.
// - `pollReturns` after `waiterGoes`: the result is dropped at once, where a Scala
//   promise keeps it, because a garbage collector frees a circle through it as well.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: a wake comes between any two steps, also while a poll runs on
//   another thread, the first poll on the caller included.
//   Not modelled: a wake between the drop of a refused poll and the refusal. The code
//   then ends the work or lets the new poll have it, and both are steps of this model.
//   Not modelled: a waiter that goes between the end of the work and its next poll.
//   A unit test has it (`a_result_that_nobody_takes_goes_with_what_it_holds`).
// - unrun Drop: `turnLost` drops a poll that its dispatcher took and never ran.
// - re-entry: a wake from inside a poll is `wake` while `polling` is 1. That a
//   dispatcher without threads does not nest its polls is a unit test
//   (`a_dispatcher_without_threads_polls_again_without_nesting`).
//
// Broken modes, each the negative control of one invariant:
// - `losesWakeDuringPoll`: a wake while a poll runs is forgotten (`noWakeIsLost`).
// - `pollsTwice`: such a wake hands over a second poll at once (`oneTurnAtATime`).
// - `endsWithWaiter`: the work goes with the one that waits, as a Rust future that
//   its owner drops (`workGoesOnlyAtItsEnd`).
// - `endsWithSystem`: the dispatcher refuses every poll once its system is gone,
//   the bug of #2699 (`noWakeIsLost`).
// - `keepsWaiter`: work that is dropped without an outcome leaves the waker of the
//   one that waits behind (`goneWorkKeepsNoWaiter`).
// - `forgetsRefusal`: a poll that the dispatcher refuses is gone, and the work waits
//   on for a wake that may never come (`noWakeIsLost`).
// - `keepsResult`: a result that nobody waits for any more stays in the outcome, and
//   a store that it holds keeps the work's waker, and so the outcome
//   (`unclaimedResultGoes`).
module detached_future {
  // The polls that run now, and those that wait at the dispatcher.
  var polling: int
  var queued: int
  // The polls that have begun.
  var polls: int
  // Whether a wake came that no poll has begun after.
  var owed: bool
  // Whether the store still has a waker of the work.
  var wakerHeld: bool
  // Whether the work has ended, and whether it has been dropped.
  var ended: bool
  var released: bool
  // Whether somebody waits, and whether the outcome has come to them.
  var waiting: bool
  var answered: bool
  // Whether the outcome keeps the waker of the one that waits, and how often that
  // one has been woken.
  var waiterHeld: bool
  var waiterWakes: int
  // Whether the outcome keeps a result that nobody can take any more.
  var resultKept: bool
  var systemUp: bool
  var mode: str

  pure val MODES = Set("correct", "losesWakeDuringPoll", "pollsTwice", "endsWithWaiter", "endsWithSystem", "keepsWaiter",
    "forgetsRefusal", "keepsResult")

  // The work starts with a poll on its caller. The wakes that come during it are
  // `wake`, too.
  action initWith(m: str): bool = all {
    polling' = 1,
    queued' = 0,
    polls' = 1,
    owed' = false,
    wakerHeld' = true,
    ended' = false,
    released' = false,
    waiting' = true,
    answered' = false,
    waiterHeld' = false,
    waiterWakes' = 0,
    systemUp' = true,
    mode' = m,
    resultKept' = false,
  }

  action init = initWith("correct")
  action initLosesWakeDuringPoll = initWith("losesWakeDuringPoll")
  action initPollsTwice = initWith("pollsTwice")
  action initEndsWithWaiter = initWith("endsWithWaiter")
  action initEndsWithSystem = initWith("endsWithSystem")
  action initKeepsWaiter = initWith("keepsWaiter")
  action initForgetsRefusal = initWith("forgetsRefusal")
  action initKeepsResult = initWith("keepsResult")

  // Whether the dispatcher takes a poll.
  def takes: bool = systemUp or mode != "endsWithSystem"

  // The store wakes the work, with the waker of its last poll.
  action wake = all {
    wakerHeld,
    val live = not(ended) and not(released)
    val hands =
      live and takes and (if (polling > 0) mode == "pollsTwice" else queued == 0)
    all {
      queued' = if (hands) queued + 1 else queued,
      owed' = (owed or live),
    },
    polling' = polling,
    polls' = polls,
    wakerHeld' = wakerHeld,
    ended' = ended,
    released' = released,
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = waiterHeld,
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // A thread of the dispatcher begins the poll that waits there.
  action pollBegins = all {
    queued > 0,
    queued' = queued - 1,
    polling' = polling + 1,
    polls' = polls + 1,
    owed' = false,
    // The poll leaves a new waker.
    wakerHeld' = true,
    ended' = ended,
    released' = released,
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = waiterHeld,
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // The poll ends and the work goes on. A wake that came meanwhile hands the next
  // poll over. The one that waits has the future now, and leaves its waker.
  action pollPends = all {
    polling == 1,
    polling' = 0,
    val again = owed and queued == 0 and takes and mode != "losesWakeDuringPoll"
    queued' = if (again) 1 else queued,
    polls' = polls,
    owed' = owed,
    wakerHeld' = wakerHeld,
    ended' = ended,
    released' = released,
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = waiting,
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  action workEnds(kept: bool): bool = all {
    polling == 1,
    polling' = 0,
    ended' = true,
    released' = true,
    answered' = waiting,
    owed' = false,
    queued' = queued,
    polls' = polls,
    wakerHeld' = wakerHeld,
    waiting' = waiting,
    waiterHeld' = false,
    waiterWakes' = if (waiterHeld) waiterWakes + 1 else waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = kept,
  }

  // The work returns, or it panics, which is its outcome as well. A result that
  // nobody waits for goes.
  action pollReturns = workEnds(not(waiting) and mode == "keepsResult")
  action pollPanics = workEnds(false)

  // The dispatcher refuses the poll that a wake asks for. That failure is the outcome
  // of the work, which goes at once.
  action refused = all {
    val fails = mode != "forgetsRefusal"
    all {
      ended' = fails,
      released' = fails,
      answered' = (fails and waiting),
      owed' = not(fails),
      waiterHeld' = (not(fails) and waiting),
      waiterWakes' = if (fails and waiterHeld) waiterWakes + 1 else waiterWakes,
    },
    polling' = 0,
    queued' = queued,
    polls' = polls,
    wakerHeld' = wakerHeld,
    waiting' = waiting,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // A wake between two polls.
  action wakeRefused = all {
    wakerHeld,
    not(ended),
    not(released),
    polling == 0,
    queued == 0,
    refused,
  }

  // A wake came during the poll, and the next one is asked for at its end.
  action pollPendsRefused = all {
    polling == 1,
    owed,
    queued == 0,
    refused,
  }

  // The dispatcher drops the poll without running it. The poll was the last to
  // hold the work when the store has let go of its waker.
  action turnLost = all {
    queued > 0,
    queued' = queued - 1,
    owed' = false,
    polling' = polling,
    polls' = polls,
    wakerHeld' = wakerHeld,
    ended' = ended,
    released' = (released or not(wakerHeld)),
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = (waiterHeld and (wakerHeld or mode == "keepsWaiter")),
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // The one that waits goes, as at a call timeout. It has the future once the first
  // poll is over.
  action waiterGoes = all {
    waiting,
    not(answered),
    polls > 1 or polling == 0,
    waiting' = false,
    released' = (released or mode == "endsWithWaiter"),
    polling' = polling,
    queued' = queued,
    polls' = polls,
    owed' = owed,
    wakerHeld' = wakerHeld,
    ended' = ended,
    answered' = answered,
    waiterHeld' = false,
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // The system terminates and is dropped.
  action systemGoes = all {
    systemUp,
    waiterHeld' = waiterHeld,
    waiterWakes' = waiterWakes,
    systemUp' = false,
    polling' = polling,
    queued' = queued,
    polls' = polls,
    owed' = owed,
    wakerHeld' = wakerHeld,
    ended' = ended,
    released' = released,
    waiting' = waiting,
    answered' = answered,
    mode' = mode,
    resultKept' = resultKept,
  }

  // The store lets go of its waker between two polls. Nothing else holds the work
  // unless a poll waits at the dispatcher.
  action storeForgets = all {
    wakerHeld,
    polling == 0,
    wakerHeld' = false,
    released' = (released or queued == 0),
    polling' = polling,
    queued' = queued,
    polls' = polls,
    owed' = owed,
    ended' = ended,
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = (waiterHeld and (queued > 0 or mode == "keepsWaiter")),
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  // Nothing is left to happen to the work.
  action rests = all {
    released,
    polling' = polling,
    queued' = queued,
    polls' = polls,
    owed' = owed,
    wakerHeld' = wakerHeld,
    ended' = ended,
    released' = released,
    waiting' = waiting,
    answered' = answered,
    waiterHeld' = waiterHeld,
    waiterWakes' = waiterWakes,
    systemUp' = systemUp,
    mode' = mode,
    resultKept' = resultKept,
  }

  action step = any {
    wake,
    pollBegins,
    pollPends,
    pollReturns,
    pollPanics,
    wakeRefused,
    pollPendsRefused,
    turnLost,
    waiterGoes,
    systemGoes,
    storeForgets,
    rests,
  }

  // The work is polled by one thread at a time, and one poll at most is on its way.
  val oneTurnAtATime = polling + queued <= 1

  // A poll that has not begun yet follows every wake.
  val noWakeIsLost = (owed and not(released)) implies polling + queued > 0

  // The work goes when it has ended, or when nothing can wake it any more.
  val workGoesOnlyAtItsEnd = released implies (ended or not(wakerHeld))

  // The outcome comes to the one that waits.
  val outcomeArrives = (ended and waiting) implies answered

  // The one that waits is woken once, unless the first poll already ended the work.
  val waiterIsWokenOnce = waiterWakes <= 1 and ((waiterWakes == 1) implies answered)

  // Work that is gone keeps nothing of the one that waits.
  val goneWorkKeepsNoWaiter = released implies not(waiterHeld)

  // The result may hold what wakes the work, and so its own outcome.
  val unclaimedResultGoes = not(resultKept)

  val invariant = all {
    oneTurnAtATime,
    noWakeIsLost,
    workGoesOnlyAtItsEnd,
    outcomeArrives,
    waiterIsWokenOnce,
    goneWorkKeepsNoWaiter,
    unclaimedResultGoes,
  }

  run wakeDuringPollIsSeenTest =
    init
      .then(wake)
      .expect(queued == 0 and polling == 1)
      .then(pollPends)
      .expect(queued == 1 and polling == 0)
      .then(pollBegins)
      .then(pollReturns)
      .expect(answered and released and polls == 2 and waiterWakes == 1)

  run workOutlivesItsWaiterTest =
    init
      .then(pollPends)
      .then(waiterGoes)
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(ended and not(answered) and not(resultKept))

  run workOutlivesItsSystemTest =
    init
      .then(pollPends)
      .then(systemGoes)
      .then(wake)
      .expect(queued == 1)
      .then(pollBegins)
      .then(pollPanics)
      .expect(answered)

  run lostTurnIsAskedForAgainTest =
    init
      .then(pollPends)
      .then(wake)
      .then(turnLost)
      .expect(queued == 0 and not(released))
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(answered)

  run refusedPollFailsTheWorkTest =
    init
      .then(pollPends)
      .then(wakeRefused)
      .expect(answered and released and waiterWakes == 1 and polls == 1)
      .then(wake)
      .expect(queued == 0)

  run refusedPollAfterTheFirstFailsTheWorkTest =
    init
      .then(wake)
      .then(pollPendsRefused)
      .expect(answered and released and waiterWakes == 0)

  run refusalFailsWorkThatNobodyWaitsForTest =
    init
      .then(pollPends)
      .then(waiterGoes)
      .then(wakeRefused)
      .expect(released and not(answered) and waiterWakes == 0)

  run forgottenWorkGoesTest =
    init
      .then(pollPends)
      .then(storeForgets)
      .expect(released and not(ended) and not(answered) and not(waiterHeld))

  run lostTurnOfForgottenWorkGoesTest =
    init
      .then(pollPends)
      .then(wake)
      .then(storeForgets)
      .expect(not(released) and waiterHeld)
      .then(turnLost)
      .expect(released and not(waiterHeld) and waiterWakes == 0)

  run losesWakeDuringPollTest =
    initLosesWakeDuringPoll.then(wake).then(pollPends).expect(not(noWakeIsLost))

  run pollsTwiceTest =
    initPollsTwice.then(wake).expect(not(oneTurnAtATime))

  run endsWithWaiterTest =
    initEndsWithWaiter.then(pollPends).then(waiterGoes).expect(not(workGoesOnlyAtItsEnd))

  run endsWithSystemTest =
    initEndsWithSystem.then(pollPends).then(systemGoes).then(wake).expect(not(noWakeIsLost))

  run forgetsRefusalTest =
    initForgetsRefusal.then(pollPends).then(wakeRefused).expect(not(noWakeIsLost))

  run keepsWaiterTest =
    initKeepsWaiter.then(pollPends).then(storeForgets).expect(not(goneWorkKeepsNoWaiter))

  run keepsResultTest =
    initKeepsResult.then(pollPends).then(waiterGoes).then(wake).then(pollBegins).then(pollReturns)
      .expect(not(unclaimedResultGoes))
}
