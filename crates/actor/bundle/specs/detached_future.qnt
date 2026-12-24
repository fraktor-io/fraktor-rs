// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// The internals of a future that a dispatcher runs to its end, whoever waits for
// it (#2587, stage 1b): `DetachedRun`, the wakers that hold it, the `Detour` that keeps
// it off the stack of the one that wakes it (#2684), and `DetachedOutcome`, where the
// one that waits leaves its waker or its callback.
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
// - `pattern/PipeToSupport.scala:30-36`: whoever completes the future hands the callback
//   to the execution context of the callback (`waiterCalls`, `callbackRuns`).
// - `dispatch/AbstractDispatcher.scala:58-63, 208-218`: a task runs whatever became
//   of the system (`systemGoes`, #2699), and `TaskInvocation.run` keeps a failure
//   of it from the thread.
// - `dispatch/Dispatcher.scala:103-118`: a dispatcher whose executor refuses a task
//   twice throws into the one that brings it. A step of a Scala `Future` then fails
//   with that exception, and what it held is let go (`wakeRefused`,
//   `pollPendsRefused`; `scala/concurrent/impl/Promise.scala:459-485`, Scala 2.13.17).
// - `testkit/CallingThreadDispatcher.scala:248`, `dispatch/ThreadPoolBuilder.scala:316-321`:
//   a dispatcher may run a task on the stack that brings it (`ownThreads` is false).
// - `dispatch/Dispatchers.scala:136`, `actor/CoordinatedShutdown.scala:717`: the internal
//   dispatcher, whose threads are the first detour.
//
// Deliberate differences from a Scala `Future`:
// - `wakeRefused`: the failure ends the work, which is dropped, and the one that waits is
//   woken. Scala hands the failure to the executor of each callback.
// - On a dispatcher that runs its tasks on the stack that brings them, the callback of a
//   Scala `Future` runs on the stack of the one that completes it. A Rust future has a
//   wake and no completion, and the store may hold a lock while it wakes, which the poll
//   and the drop of the work take as well. So both go to the `Detour`
//   (`storeStackStaysFree`; docs/pekko-differences/2684-poll-beside-the-wake.yaml).
// - `turnLost`: an executor may take a poll and drop it without a word. A later wake
//   asks for another one. The callback of a Scala `Future` is then gone for good.
// - `storeForgets`: when nothing can wake the work any more it is dropped, and the
//   one that waits never gets an answer, as with a promise that nobody completes.
//   Its waker or its callback is let go then: a garbage collector frees a circle of the
//   promise and the one that waits, and Rust does not.
// - `pollReturns` after `waiterGoes`: the result is dropped at once, where a Scala
//   promise keeps it, because a garbage collector frees a circle through it as well.
// - `systemGoes`: work that only a system without threads can go on with goes with it. On
//   the JVM each dispatcher has threads, or the one that completes the future has them.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: a wake comes between any two steps, also while a poll runs on
//   another thread, the first poll on the caller included. So does the end of the system,
//   also while a poll runs that ends with it (`cutOff`).
//   Not modelled: a wake between the drop of a refused poll and the refusal. The code
//   then ends the work or lets the new poll have it, and both are steps of this model.
//   Not modelled: a system that goes while a task waits for its next drive. Its drop runs
//   or drops that task first, which are `pollBegins`, `endRuns` and `turnLost`.
//   Not modelled: a detour whose threads refuse or drop a task. It goes to the system
//   then, as with a detour that has none (`detour_test.rs`).
// - unrun Drop: `turnLost` drops a poll that its dispatcher took and never ran. The drop of
//   an end that waits does what `endRuns` does
//   (`the_end_of_refused_work_leaves_the_stack_of_the_one_that_wakes`).
// - re-entry: a wake from inside a poll is `wake` while `polling` is 1. The next poll of a
//   dispatcher without threads begins where that one ended, and does not nest (`pollPends`,
//   `a_dispatcher_without_threads_polls_again_without_nesting`).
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
// - `pollsOnTheStack`: a dispatcher without threads polls on the stack of the wake, as
//   before #2684 (`storeStackStaysFree`).
// - `endsOnTheStack`: refused or forgotten work is dropped on the stack of the store, as
//   before #2684 (`storeStackStaysFree`).
// - `losesTheEnd`: the detour never runs that drop (`workIsLetGo`).
// - `staysAfterSystem`: the end of a system without threads leaves its work behind
//   (`nothingWaitsForAGoneSystem`).
// - `dropsCallback`: the callback goes with the future that it was left with
//   (`outcomeArrives`).
module detached_future {
  // Where the one that waits stands.
  // - "starts": the call that starts the work has not returned.
  // - "has": it has the future, and has not asked.
  // - "waits": it has asked, and asks again when it is woken.
  // - "answered": it has the outcome.
  // - "gone": it has dropped the future.
  // - "calls": it has left a callback instead, for work that goes on.
  // - "handedOver", "called": the callback is a task of its executor, and has run.
  // - "refused": that executor has refused it, and reports that.
  // - "unheard": the callback went without a call.
  // - "misused": a callback for a future that has given its outcome away. That panics.
  type State = {
    // Whether the dispatcher runs its tasks on threads of its own. Else it runs a task on
    // the stack that brings it.
    ownThreads: bool,
    // Where the detour leads: to "threads", or to the next drive or tick of a "system" that
    // has none. An executor that belongs to no system has "none".
    detour: str,
    systemUp: bool,
    // The polls that run now, and those on their way.
    polling: int,
    queued: int,
    // The polls that have begun.
    polls: int,
    // Whether a wake came that no poll has begun after.
    owed: bool,
    // Whether the store still has a waker of the work.
    wakerHeld: bool,
    // Whether the work has an outcome, whether its drop is on its way to the detour, and
    // whether it has been dropped.
    ended: bool,
    endQueued: bool,
    released: bool,
    // Whether the store was on the stack where the work was last polled or dropped.
    onStoreStack: bool,
    waiter: str,
    // Whether the outcome keeps the waker of the one that waits, and how often that one
    // has been woken.
    waiterHeld: bool,
    waiterWakes: int,
    // Whether the executor of the callback refuses it.
    refusesCall: bool,
    // Whether the outcome, or the callback on its way, holds a result.
    resultHeld: bool,
  }

  // The last step, for the replay.
  type Action =
    | Init({ ownThreads: bool, detour: str })
    | Wake
    | WakeRefused
    | StoreForgets
    | PollBegins
    | PollPends
    | PollReturns
    | PollPanics
    | PollPendsRefused
    | TurnLost
    | EndRuns
    | SystemGoes
    | WaiterAsks
    | WaiterCalls
    | WaiterCallsInVain
    | CallbackRuns
    | WaiterGoes
    | Rests

  var s: State
  var mode: str
  var lastAction: Action

  pure val MODES = Set("correct", "losesWakeDuringPoll", "pollsTwice", "endsWithWaiter", "endsWithSystem", "keepsWaiter",
    "forgetsRefusal", "keepsResult", "pollsOnTheStack", "endsOnTheStack", "losesTheEnd", "staysAfterSystem",
    "dropsCallback")

  // The work starts with a poll on its caller. The wakes that come during it are
  // `wake`, too.
  action startOn(ownThreads: bool, detour: str, m: str): bool = all {
    s' = {
      ownThreads: ownThreads, detour: detour, systemUp: true,
      polling: 1, queued: 0, polls: 1, owed: false, wakerHeld: true,
      ended: false, endQueued: false, released: false, onStoreStack: false,
      waiter: "starts", waiterHeld: false, waiterWakes: 0, refusesCall: false, resultHeld: false,
    },
    mode' = m,
    lastAction' = Init({ ownThreads: ownThreads, detour: detour }),
  }

  action initWith(m: str): bool = {
    nondet ownThreads = Set(true, false).oneOf()
    nondet detour = Set("threads", "system", "none").oneOf()
    startOn(ownThreads, detour, m)
  }

  action init = initWith("correct")

  action take(name: Action, following: State): bool = all {
    s' = following,
    mode' = mode,
    lastAction' = name,
  }

  // ---- Where a task goes ----

  // Whether the detour takes a task off the stack that brings it.
  pure def detourTakes(st: State): bool = st.detour == "threads" or (st.detour == "system" and st.systemUp)

  // Whether nothing but the system goes on with the work.
  pure def needsSystem(st: State): bool = not(st.ownThreads) and st.detour == "system"

  // Whether the system went while a poll ran that ends with it. The first poll belongs to
  // its caller, and the work goes after it.
  pure def cutOff(st: State): bool =
    needsSystem(st) and not(st.systemUp) and st.polling > 0 and st.waiter != "starts"

  // Whether a wake still reaches the work.
  pure def isLive(st: State): bool = not(st.ended) and not(st.endQueued) and not(st.released) and not(cutOff(st))

  // Whether the dispatcher takes a poll.
  pure def takesPolls(st: State, m: str): bool = st.systemUp or m != "endsWithSystem"

  // ---- The end of the work ----

  // The work is dropped, and its outcome comes to the one that waits: a task is woken, and
  // a callback goes to its executor.
  pure def dropWithOutcome(st: State, result: bool, m: str): State = {
    val waiter = if (st.waiter != "calls") st.waiter else if (st.refusesCall) "refused" else "handedOver"
    { ...st, ended: true, endQueued: false, released: true, owed: false, waiter: waiter, waiterHeld: false,
      waiterWakes: if (st.waiterHeld) st.waiterWakes + 1 else st.waiterWakes,
      resultHeld: result and (waiter.in(Set("starts", "has", "waits", "handedOver")) or m == "keepsResult") }
  }

  // The work is dropped without an outcome, and lets go of the one that waits.
  pure def dropWithout(st: State, m: str): State =
    { ...st, endQueued: false, released: true, owed: false, waiter: if (st.waiter == "calls") "unheard" else st.waiter,
      waiterHeld: st.waiterHeld and m == "keepsWaiter" }

  pure def dropWork(st: State, m: str): State = if (st.ended) dropWithOutcome(st, false, m) else dropWithout(st, m)

  // Nobody polls the work any more. Its drop leaves this stack where the detour takes it.
  pure def endWork(st: State, onStoreStack: bool, m: str): State =
    if (detourTakes(st) and m != "endsOnTheStack") { ...st, endQueued: m != "losesTheEnd", owed: false }
    else dropWork({ ...st, onStoreStack: onStoreStack }, m)

  // The poll that ran is over. After the first one its caller has the future.
  pure def pollOver(st: State): State =
    { ...st, polling: 0, waiter: if (st.waiter == "starts") "has" else st.waiter }

  // ---- The store ----

  // The poll that a wake asks for: at the dispatcher, at the detour, or here.
  pure def handOver(st: State, m: str): State =
    if (st.ownThreads or (detourTakes(st) and m != "pollsOnTheStack")) { ...st, queued: st.queued + 1 }
    else if (st.detour == "none" or m == "pollsOnTheStack")
      { ...st, polling: st.polling + 1, polls: st.polls + 1, owed: false, onStoreStack: true }
    else st

  // The store wakes the work, with the waker of its last poll.
  action wake = all {
    s.wakerHeld,
    take(Wake, {
      val hands = takesPolls(s, mode) and (if (s.polling > 0) mode == "pollsTwice" else s.queued == 0)
      if (not(isLive(s))) s else if (hands) handOver({ ...s, owed: true }, mode) else { ...s, owed: true }
    }),
  }

  // The dispatcher refuses the poll that a wake between two polls asks for. That failure is
  // the outcome of the work.
  action wakeRefused = all {
    s.wakerHeld,
    isLive(s),
    s.polling + s.queued == 0,
    take(WakeRefused,
      if (mode == "forgetsRefusal") { ...s, owed: true } else endWork({ ...s, ended: true }, true, mode)),
  }

  // The store lets go of its waker between two polls. Nothing else holds the work unless a
  // poll or the end of the work is on its way.
  action storeForgets = all {
    s.wakerHeld,
    s.polling == 0,
    take(StoreForgets, {
      val forgotten = { ...s, wakerHeld: false }
      if (s.queued > 0 or s.endQueued or s.released) forgotten else endWork(forgotten, true, mode)
    }),
  }

  // ---- The threads, and the drives of the system ----

  // The poll on its way begins, on a thread of the dispatcher or at the detour.
  action pollBegins = all {
    s.queued > 0,
    s.ownThreads or detourTakes(s),
    // The poll leaves a new waker.
    take(PollBegins, { ...s, queued: s.queued - 1, polling: s.polling + 1, polls: s.polls + 1, owed: false,
      wakerHeld: true, onStoreStack: false }),
  }

  // The poll ends and the work goes on. A wake that came meanwhile hands the next poll over.
  // A dispatcher without threads would run that one on this stack, so it begins here.
  action pollPends = all {
    s.polling == 1,
    take(PollPends, {
      val again = s.owed and s.queued == 0 and takesPolls(s, mode) and mode != "losesWakeDuringPoll"
      if (cutOff(s)) dropWithout(pollOver(s), mode)
      else if (again and s.ownThreads) { ...pollOver(s), queued: 1 }
      else if (again) { ...s, polls: s.polls + 1, owed: false, wakerHeld: true }
      else if (needsSystem(s) and not(s.systemUp) and mode != "staysAfterSystem") dropWithout(pollOver(s), mode)
      else pollOver(s)
    }),
  }

  // The work returns, or it panics, which is its outcome as well.
  action pollReturns = all {
    s.polling == 1,
    take(PollReturns, dropWithOutcome(pollOver(s), true, mode)),
  }

  action pollPanics = all {
    s.polling == 1,
    take(PollPanics, dropWithOutcome(pollOver(s), false, mode)),
  }

  // A wake came during the poll, and the dispatcher refuses the next one at its end.
  action pollPendsRefused = all {
    s.polling == 1,
    s.owed,
    s.queued == 0,
    not(cutOff(s)),
    take(PollPendsRefused, if (mode == "forgetsRefusal") pollOver(s) else dropWithOutcome(pollOver(s), false, mode)),
  }

  // The executor drops the poll without running it. The poll was the last to hold the work
  // when the store has let go of its waker.
  action turnLost = all {
    s.queued > 0,
    s.ownThreads or s.detour == "threads",
    take(TurnLost, {
      val lost = { ...s, queued: s.queued - 1, owed: false }
      if (s.wakerHeld) lost else endWork(lost, false, mode)
    }),
  }

  // The detour drops the work, and the one that waits hears of its end.
  action endRuns = all {
    s.endQueued,
    take(EndRuns, dropWork({ ...s, onStoreStack: false }, mode)),
  }

  // The system terminates and is dropped. Work that needs it goes with it, but for a poll
  // that runs, after which it goes.
  action systemGoes = all {
    s.systemUp,
    s.detour == "system" implies not(s.endQueued) and (s.ownThreads or s.queued == 0),
    take(SystemGoes, {
      val gone = { ...s, systemUp: false }
      if (needsSystem(s) and s.polling == 0 and not(s.released) and mode != "staysAfterSystem")
        dropWithout({ ...gone, onStoreStack: false }, mode)
      else gone
    }),
  }

  // ---- The one that waits ----

  // It polls the future. Work that went without an outcome keeps no waker.
  action waiterAsks = all {
    s.waiter == "has" or (s.waiter == "waits" and s.released),
    take(WaiterAsks, if (s.ended and s.released) { ...s, waiter: "answered", resultHeld: false }
      else { ...s, waiter: "waits", waiterHeld: not(s.released) }),
  }

  // The callback is a task of its executor as soon as there is an outcome.
  pure def leaveCallback(st: State, refuses: bool, m: str): State = {
    val left = { ...st, waiter: "calls", waiterHeld: false, refusesCall: refuses }
    if (st.waiter == "answered") { ...st, waiter: "misused" }
    else if (st.ended and st.released) dropWithOutcome(left, st.resultHeld, m)
    else if (st.released or m == "dropsCallback") { ...left, waiter: "unheard" }
    else left
  }

  // It gives the future away for a callback, whose executor takes it. The drop of the future
  // takes nothing along.
  action waiterCalls = all {
    s.waiter.in(Set("has", "waits", "answered")),
    take(WaiterCalls, leaveCallback(s, false, mode)),
  }

  // The same with an executor that refuses the callback.
  action waiterCallsInVain = all {
    s.waiter.in(Set("has", "waits", "answered")),
    take(WaiterCallsInVain, leaveCallback(s, true, mode)),
  }

  action callbackRuns = all {
    s.waiter == "handedOver",
    take(CallbackRuns, { ...s, waiter: "called", resultHeld: false }),
  }

  // It drops the future, as at a call timeout.
  action waiterGoes = all {
    s.waiter.in(Set("has", "waits")),
    take(WaiterGoes, { ...s, waiter: "gone", waiterHeld: false, released: s.released or mode == "endsWithWaiter",
      resultHeld: s.resultHeld and mode == "keepsResult" }),
  }

  // Nothing is left to happen to the work.
  action rests = all {
    s.released or (not(s.wakerHeld) and s.polling + s.queued == 0 and not(s.endQueued)),
    take(Rests, s),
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
    endRuns,
    waiterAsks,
    waiterCalls,
    waiterCallsInVain,
    callbackRuns,
    waiterGoes,
    systemGoes,
    storeForgets,
    rests,
  }

  // The work is polled by one thread at a time, and one poll at most is on its way.
  val oneTurnAtATime = s.polling + s.queued <= 1

  // A poll that has not begun yet follows every wake.
  val noWakeIsLost = (s.owed and not(s.released)) implies s.polling + s.queued > 0

  // The work goes when it has ended, when nothing can wake it any more, or when nothing can
  // poll it any more.
  val workGoesOnlyAtItsEnd =
    s.released implies (s.ended or not(s.wakerHeld) or (needsSystem(s) and not(s.systemUp)))

  // Work that has ended, or that nothing can wake any more, is dropped, now or on its way.
  val workIsLetGo =
    (s.ended or not(s.wakerHeld)) implies (s.released or s.endQueued or s.polling + s.queued > 0)

  // The outcome comes to the one that waits, and a callback goes unheard only where there is
  // none.
  val outcomeArrives = and {
    (s.ended and s.released) implies s.waiter != "calls",
    (s.ended and s.released and s.waiter == "waits") implies s.waiterWakes == 1,
    s.waiter == "unheard" implies (s.released and not(s.ended)),
  }

  // The one that waits is woken once, and only when there is an outcome.
  val waiterIsWokenOnce = s.waiterWakes <= 1 and (s.waiterWakes == 1 implies (s.ended and s.released))

  // Work that is gone keeps nothing of the one that waits.
  val goneWorkKeepsNoWaiter = s.released implies (not(s.waiterHeld) and s.waiter != "calls")

  // The result may hold what wakes the work, and so its own outcome.
  val unclaimedResultGoes = s.resultHeld implies s.waiter.in(Set("has", "waits", "handedOver"))

  // The store may hold a lock that the work takes, so nothing of the work happens on its
  // stack as long as the detour takes it.
  val storeStackStaysFree = s.onStoreStack implies not(detourTakes(s))

  // Nothing polls such work any more.
  val nothingWaitsForAGoneSystem = (needsSystem(s) and not(s.systemUp)) implies (s.released or s.polling > 0)

  val invariant = all {
    oneTurnAtATime,
    noWakeIsLost,
    workGoesOnlyAtItsEnd,
    workIsLetGo,
    outcomeArrives,
    waiterIsWokenOnce,
    goneWorkKeepsNoWaiter,
    unclaimedResultGoes,
    storeStackStaysFree,
    nothingWaitsForAGoneSystem,
  }

  // ---- The hosts of the runs ----

  // A dispatcher with threads, in a system whose internal dispatcher has its own.
  action onThreads(m: str): bool = startOn(true, "threads", m)
  // A calling-thread dispatcher in such a system.
  action onTheCaller(m: str): bool = startOn(false, "threads", m)
  // A system that has no threads at all.
  action withoutThreads(m: str): bool = startOn(false, "system", m)
  // The only dispatcher of its system that has threads.
  action onTheOnlyThreads(m: str): bool = startOn(true, "system", m)
  // An executor of no system, which runs each task on the stack that brings it.
  action withoutDetour(m: str): bool = startOn(false, "none", m)

  run wakeDuringPollIsSeenTest =
    onThreads("correct")
      .then(wake)
      .expect(s.queued == 0 and s.polling == 1)
      .then(pollPends)
      .expect(s.queued == 1 and s.polling == 0)
      .then(waiterAsks)
      .then(pollBegins)
      .then(pollReturns)
      .expect(s.released and s.polls == 2 and s.waiterWakes == 1 and s.resultHeld)
      .then(waiterAsks)
      .expect(s.waiter == "answered" and not(s.resultHeld))

  run workOutlivesItsWaiterTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterGoes)
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(s.ended and s.released and s.waiter == "gone" and not(s.resultHeld))

  run waiterGoesWithTheResultTest =
    onThreads("correct").then(pollReturns).expect(s.resultHeld).then(waiterGoes).expect(not(s.resultHeld))

  run workOutlivesItsSystemTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterAsks)
      .then(systemGoes)
      .then(wake)
      .expect(s.queued == 1)
      .then(pollBegins)
      .then(pollPanics)
      .then(waiterAsks)
      .expect(s.waiter == "answered")

  run lostTurnIsAskedForAgainTest =
    onThreads("correct")
      .then(pollPends)
      .then(wake)
      .then(turnLost)
      .expect(s.queued == 0 and not(s.released))
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(s.released)

  run refusedPollFailsTheWorkTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterAsks)
      .then(wakeRefused)
      .expect(s.endQueued and not(s.released) and s.waiterHeld)
      .then(endRuns)
      .expect(s.ended and s.released and s.waiterWakes == 1 and s.polls == 1)
      .then(wake)
      .expect(s.queued == 0)

  run refusedPollAfterTheFirstFailsTheWorkTest =
    onThreads("correct")
      .then(wake)
      .then(pollPendsRefused)
      .expect(s.ended and s.released and s.waiterWakes == 0)

  run refusalFailsWorkThatNobodyWaitsForTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterGoes)
      .then(wakeRefused)
      .then(endRuns)
      .expect(s.released and s.waiter == "gone" and s.waiterWakes == 0)

  run forgottenWorkGoesTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterAsks)
      .then(storeForgets)
      .expect(s.endQueued and not(s.released))
      .then(endRuns)
      .expect(s.released and not(s.ended) and not(s.waiterHeld) and s.waiterWakes == 0)

  run lostTurnOfForgottenWorkGoesTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterAsks)
      .then(wake)
      .then(storeForgets)
      .expect(not(s.released) and not(s.endQueued) and s.waiterHeld)
      .then(turnLost)
      .then(endRuns)
      .expect(s.released and not(s.waiterHeld) and s.waiterWakes == 0)

  // `CallingThreadDispatcher.scala:248`: the poll that a wake asks for leaves the stack of the
  // wake. The one that a poll asks for follows it.
  run pollTakesTheDetourTest =
    onTheCaller("correct")
      .then(pollPends)
      .then(wake)
      .expect(s.queued == 1 and s.polling == 0 and not(s.onStoreStack))
      .then(pollBegins)
      .then(wake)
      .then(pollPends)
      .expect(s.polling == 1 and s.queued == 0 and s.polls == 3)
      .then(pollReturns)
      .expect(s.released and not(s.onStoreStack))

  run systemWithoutThreadsTakesItsWorkAlongTest =
    withoutThreads("correct")
      .then(pollPends)
      .then(waiterAsks)
      .then(systemGoes)
      .expect(s.released and not(s.ended) and not(s.waiterHeld))
      .then(wake)
      .expect(s.queued == 0 and s.polls == 1)

  run pollThatRunsAsItsSystemGoesIsTheLastTest =
    withoutThreads("correct")
      .then(pollPends)
      .then(wake)
      .then(pollBegins)
      .then(systemGoes)
      .expect(s.polling == 1 and not(s.released))
      .then(wake)
      .then(pollPends)
      .expect(s.released and not(s.ended) and s.polls == 2)

  run resultOfTheLastPollArrivesTest =
    withoutThreads("correct")
      .then(pollPends)
      .then(wake)
      .then(pollBegins)
      .then(systemGoes)
      .then(pollReturns)
      .then(waiterAsks)
      .expect(s.waiter == "answered")

  // The first poll belongs to its caller, who may still be in it when the system has gone.
  run firstPollGoesOnWithoutItsSystemTest =
    withoutThreads("correct")
      .then(systemGoes)
      .then(wake)
      .then(pollPends)
      .expect(s.polling == 1 and s.polls == 2)
      .then(pollPends)
      .expect(s.released and s.waiter == "has")
      .then(waiterAsks)
      .expect(s.waiter == "waits" and not(s.waiterHeld))

  // Then nobody but the store is left to drop the work.
  run endStaysWhereNobodyTakesItTest =
    onTheOnlyThreads("correct")
      .then(pollPends)
      .then(systemGoes)
      .then(storeForgets)
      .expect(s.released and s.onStoreStack)

  run executorWithoutDetourPollsOnTheStackTest =
    withoutDetour("correct")
      .then(pollPends)
      .then(wake)
      .expect(s.polling == 1 and s.polls == 2 and s.onStoreStack)
      .then(pollReturns)
      .expect(s.released)

  run callbackIsATaskOfItsExecutorTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterCalls)
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(s.waiter == "handedOver" and s.resultHeld)
      .then(callbackRuns)
      .expect(s.waiter == "called" and not(s.resultHeld))

  run callbackAfterTheEndIsATaskAtOnceTest =
    onThreads("correct")
      .then(pollReturns)
      .then(waiterCalls)
      .expect(s.waiter == "handedOver" and s.resultHeld)

  run refusedCallbackIsNotCalledTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterCallsInVain)
      .then(wake)
      .then(pollBegins)
      .then(pollReturns)
      .expect(s.waiter == "refused" and not(s.resultHeld))

  run callbackOfForgottenWorkGoesUnheardTest =
    onThreads("correct")
      .then(pollPends)
      .then(waiterCalls)
      .then(storeForgets)
      .expect(s.waiter == "calls")
      .then(endRuns)
      .expect(s.waiter == "unheard")

  run callbackForWorkThatIsGoneGoesUnheardTest =
    onThreads("correct")
      .then(pollPends)
      .then(storeForgets)
      .then(endRuns)
      .then(waiterCalls)
      .expect(s.waiter == "unheard")

  run callbackAfterTheAnswerIsMisuseTest =
    onThreads("correct")
      .then(pollReturns)
      .then(waiterAsks)
      .then(waiterCalls)
      .expect(s.waiter == "misused")

  run losesWakeDuringPollTest =
    onThreads("losesWakeDuringPoll").then(wake).then(pollPends).expect(not(noWakeIsLost))

  run pollsTwiceTest =
    onThreads("pollsTwice").then(wake).expect(not(oneTurnAtATime))

  run endsWithWaiterTest =
    onThreads("endsWithWaiter").then(pollPends).then(waiterGoes).expect(not(workGoesOnlyAtItsEnd))

  run endsWithSystemTest =
    onThreads("endsWithSystem").then(pollPends).then(systemGoes).then(wake).expect(not(noWakeIsLost))

  run forgetsRefusalTest =
    onThreads("forgetsRefusal").then(pollPends).then(wakeRefused).expect(not(noWakeIsLost))

  run keepsWaiterTest =
    onThreads("keepsWaiter").then(pollPends).then(waiterAsks).then(storeForgets).then(endRuns)
      .expect(not(goneWorkKeepsNoWaiter))

  run keepsResultTest =
    onThreads("keepsResult").then(pollPends).then(waiterGoes).then(wake).then(pollBegins).then(pollReturns)
      .expect(not(unclaimedResultGoes))

  run pollsOnTheStackTest =
    onTheCaller("pollsOnTheStack").then(pollPends).then(wake).expect(not(storeStackStaysFree))

  run endsOnTheStackTest =
    onThreads("endsOnTheStack").then(pollPends).then(storeForgets).expect(not(storeStackStaysFree))

  run refusedWorkEndsOnTheStackTest =
    onThreads("endsOnTheStack").then(pollPends).then(wakeRefused).expect(not(storeStackStaysFree))

  run losesTheEndTest =
    onThreads("losesTheEnd").then(pollPends).then(wakeRefused).expect(not(workIsLetGo))

  run staysAfterSystemTest =
    withoutThreads("staysAfterSystem").then(pollPends).then(systemGoes).expect(not(nothingWaitsForAGoneSystem))

  run dropsCallbackTest =
    onThreads("dropsCallback").then(pollPends).then(waiterCalls).expect(not(outcomeArrives))
}
