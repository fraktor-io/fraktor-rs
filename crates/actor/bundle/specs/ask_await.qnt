// spec-kind: interface
// One ask with a deadline from outside the actor system, to a recipient that
// replies only when told to, awaited by one task through `.await` (#2449).
// The task polls the ask's future with one of two wakers, so that a later
// poll can come from another waker, as when the future moves to another task.
// Each action ends after what it sends has arrived.
//
// Pekko's ask returns a Future that completes once: with the first reply (a
// normal value, Status.Success, or Status.Failure, AskSupport.scala
// L621-629), or with AskTimeoutException at its deadline.
// PromiseActorRef.apply reserves the deadline on the scheduler before the
// question is built or sent, so it runs with nobody waiting (AskSupport.scala
// L717-747, scheduleOnce at L728). Whatever completes the future, a reply or
// the timeout, cancels the reservation (onComplete, L742-745). Dropping the
// Future cancels nothing. A reply after the timeout ran finds the future
// completed and goes to dead letters (L626-628). The timeout rides on the
// scheduler of the asked recipient's system (L379, L725), whose close drops
// it without running it (LightArrayRevolverScheduler.scala L188-210), so an
// ask that is pending then never expires, and a later reply still completes
// it. fraktor keeps the deadline on the host's real-time timer and not on
// that scheduler, and the end of the system cancels it there
// (#2475 moves it to that scheduler). A callback on the
// Future (onComplete) runs once, after the result is
// set, and sees it.
//
// The rest is the Rust path, which Pekko has no counterpart of: the future is
// polled, keeps the waker of its last pending poll, and wakes it once when
// the ask settles. A poll looks at the ask, so a deadline that passed with
// the timer not yet run settles the ask as timed out at that poll. That is
// a temporary difference in when an ask ends, which #2475 removes: Pekko ends
// it only from the scheduler, while a look here, and the end of the asked
// system, end it as soon as the clock says so. A poll never touches the
// reservation of a pending ask (#2408). The waker is woken after the result
// is recorded and the ask's lock is released: a waker that polls the future
// again from inside its wake (re-entry) finds it ready. Dropping the future
// lets go of its waker and leaves the ask and its deadline running. The clock
// passing the deadline and the timer running its reserved decision (`armed`)
// are two steps. The timer's run is two steps too: it decides that the
// deadline came (`decided`, Pekko's scheduler taking the task out of its
// wheel, LightArrayRevolverScheduler.scala L346-364), and another thread
// delivers the timeout (the task's run on the dispatcher). A reply between
// the two still wins, as the timeout only tries to complete the promise. The
// end of the system between the two does not take the timeout back, as
// Pekko's close reaches only the tasks that are still in the wheel.
//
// A host may have no wait clock (`hasClock`). There no look can tell that the
// deadline passed, and only the timer ends the ask, as in Pekko; once the
// timer has decided, a look and the end of the system know it as well. An end
// of the system that judged by the clock alone would discard a deadline whose
// timeout is on its way (bugTerminateForgetsDecision).
//
// Between the clock's passing and the timer's decision a poll settles the ask as timed out, which
// stops the decision and wakes its own task from inside that poll while
// dispatching any piped recipient delivery asynchronously on the dispatcher
// (`PipeToSupport.scala` L31-36, #164) rather than synchronously on the
// polling thread (`observerDeliveries == 0`), while a reply completes the ask
// with the reply and stops the decision, matching Pekko's PromiseActorRef.!
// (AskSupport.scala L615-630) racing against the timeout callback (L728-741)
// (#140).
//
// The pending poll always keeps its new waker in place of the old one, which
// it hands back, without comparing them with will_wake: the copy of the waker
// is made before the lock is taken, so a comparison would save nothing.
//
// A waker is code the ask does not own and may panic in its wake. The ask
// absorbs the panic (wake_all), so a wake completes in the model; the
// replay's second waker panics, which pollFromAnotherWakerTest wakes.
module ask_await {
  type Outcome = Pending | Replied | Failed | TimedOut
  type Action =
    Start | StartWithoutClock | PollFirst | PollSecond | Reply | Fail | PassDeadline | DecideTimer | DeliverTimer | Terminate | DropFuture
  type WakerName = NoWaker | FirstWaker | SecondWaker
  // What the ask's slot keeps for the task that awaits it.
  type Awaiter = Idle | Waiting(WakerName) | Settled
  // What a poll answers, with the waker it lets go of.
  type AwaiterStep = Ready(WakerName) | PendingStep(WakerName)
  // One waker: the copies of it the ask keeps, how many times it was woken,
  // and how many of those wakes polled the future from inside the wake and
  // found it still pending (a wake before the result was readable).
  type Probe = { registered: int, wakes: int, earlyWakes: int }
  type AwaitState = {
    // What the task's last poll returned: Pending when it was pending or no
    // poll has returned yet.
    ready: Outcome,
    // The ask's deadline decisions reserved on the timer, neither run nor
    // cancelled.
    armed: int,
    first: Probe,
    second: Probe,
    dropped: bool,
    systemTerminated: bool,
    observerDeliveries: int,
  }

  var s: AwaitState
  // The ask's result, which only a poll reads.
  var outcome: Outcome
  var awaiter: Awaiter
  // The host has a wait clock, which a look at the ask reads.
  var hasClock: bool
  // The deadline has passed in real time.
  var clockPassed: bool
  // The timer has decided that the deadline came.
  var decided: bool
  // The timeout of that decision is on its way.
  var delivering: bool
  // The asked recipient's system discarded the deadline.
  var discarded: bool
  // How many times the ask's result was decided.
  var completions: int
  // The waker of the task's last poll that returned pending.
  var lastWaker: WakerName
  var lastAction: Action

  pure val unregistered: Probe = { registered: 0, wakes: 0, earlyWakes: 0 }

  // A poll by `waker`: a pending ask keeps `waker` in place of the waker it
  // kept, and hands that one back; a settled one keeps nothing.
  pure def pollAwaiter(a: Awaiter, waker: WakerName): (Awaiter, AwaiterStep) =
    match a {
      | Idle => (Waiting(waker), PendingStep(NoWaker))
      | Waiting(replaced) => (Waiting(waker), PendingStep(replaced))
      | Settled => (Settled, Ready(waker))
    }

  // The ask settles: the waiting waker, if any, is the one to wake.
  pure def settleAwaiter(a: Awaiter): (Awaiter, WakerName) =
    match a {
      | Waiting(waker) => (Settled, waker)
      | Idle => (Settled, NoWaker)
      | Settled => (Settled, NoWaker)
    }

  // The future is dropped: a pending ask lets go of its waker.
  pure def releaseAwaiter(a: Awaiter): (Awaiter, WakerName) =
    match a {
      | Waiting(waker) => (Idle, waker)
      | Idle => (Idle, NoWaker)
      | Settled => (Settled, NoWaker)
    }

  pure def kept(a: Awaiter, waker: WakerName): int =
    match a {
      | Waiting(w) => if (w == waker) 1 else 0
      | Idle => 0
      | Settled => 0
    }

  // The probes as the ask keeps `a`, with `woken` woken once.
  pure def probes(r: AwaitState, a: Awaiter, woken: WakerName): AwaitState = {
    ...r,
    first: {
      ...r.first,
      registered: kept(a, FirstWaker),
      wakes: r.first.wakes + (if (woken == FirstWaker) 1 else 0),
      earlyWakes: r.first.earlyWakes,
    },
    second: {
      ...r.second,
      registered: kept(a, SecondWaker),
      wakes: r.second.wakes + (if (woken == SecondWaker) 1 else 0),
      earlyWakes: r.second.earlyWakes,
    },
  }

  pure def due(passed: bool, gone: bool, result: Outcome): bool = passed and not(gone) and result == Pending

  // What the ask knows of its deadline: its clock's reading, if it has one, or
  // the timer's decision.
  val knownPassed: bool = decided or (hasClock and clockPassed)

  // The ask settles with `result`: its deadline stops, and its waiting waker
  // is woken once.
  pure def settled(r: AwaitState, a: Awaiter, result: Outcome): (AwaitState, Awaiter, Outcome) = {
    val woken = settleAwaiter(a)
    (probes({ ...r, armed: 0 }, woken._1, woken._2), woken._1, result)
  }

  // The ask starts: its deadline is reserved before the question is sent
  // (AskSupport.scala L728), whether or not anyone will look at the ask.
  action startOn(clock: bool, label: Action): bool = all {
    s' = {
      ready: Pending,
      armed: 1,
      first: unregistered,
      second: unregistered,
      dropped: false,
      systemTerminated: false,
      observerDeliveries: 0,
    },
    outcome' = Pending,
    awaiter' = Idle,
    hasClock' = clock,
    clockPassed' = false,
    decided' = false,
    delivering' = false,
    discarded' = false,
    completions' = 0,
    lastWaker' = NoWaker,
    lastAction' = label,
  }
  action start: bool = startOn(true, Start)
  action startWithoutClock: bool = startOn(false, StartWithoutClock)
  action init: bool = any { start, startWithoutClock }

  action transition(
    after: (AwaitState, Awaiter, Outcome),
    passed: bool,
    gone: bool,
    waker: WakerName,
    label: Action,
  ): bool = all {
    decided' = decided,
    delivering' = delivering,
    change(after, passed, gone, waker, label),
  }

  action change(
    after: (AwaitState, Awaiter, Outcome),
    passed: bool,
    gone: bool,
    waker: WakerName,
    label: Action,
  ): bool = all {
    hasClock' = hasClock,
    s' = after._1,
    awaiter' = after._2,
    outcome' = after._3,
    clockPassed' = passed,
    discarded' = gone,
    completions' = completions + (if (outcome == Pending and after._3 != Pending) 1 else 0),
    lastWaker' = waker,
    lastAction' = label,
  }

  // The task polls the future with `waker`. The poll first looks at the ask,
  // which settles it as timed out once its deadline has passed. A pending
  // ask keeps the waker.
  pure def poll(
    r: AwaitState,
    a: Awaiter,
    result: Outcome,
    passed: bool,
    gone: bool,
    waker: WakerName,
  ): (AwaitState, Awaiter, Outcome) = {
    val looked = if (due(passed, gone, result)) settled(r, a, TimedOut) else (r, a, result)
    val stepped = pollAwaiter(looked._2, waker)
    match stepped._2 {
      | Ready(_) => ({ ...probes(looked._1, stepped._1, NoWaker), ready: looked._3 }, stepped._1, looked._3)
      | PendingStep(_) => (
          { ...probes(looked._1, stepped._1, NoWaker), ready: Pending },
          stepped._1,
          looked._3,
        )
    }
  }

  action pollWith(waker: WakerName, label: Action): bool = {
    val after = poll(s, awaiter, outcome, knownPassed, discarded, waker)
    all {
      not(s.dropped),
      transition(after, clockPassed, discarded, if (after._1.ready == Pending) waker else lastWaker, label),
    }
  }
  action pollFirst: bool = pollWith(FirstWaker, PollFirst)
  action pollSecond: bool = pollWith(SecondWaker, PollSecond)

  // The recipient replies, or fails with Status.Failure. Matching Pekko's
  // PromiseActorRef.! (AskSupport.scala L615-630), a reply arriving before
  // the timeout timer runs completes the ask even if the clock has passed the
  // deadline; one after the ask settled changes nothing.
  action answer(result: Outcome, label: Action): bool =
    transition(
      if (outcome != Pending) (s, awaiter, outcome)
      else settled(s, awaiter, result),
      clockPassed,
      discarded,
      lastWaker,
      label,
    )
  action reply: bool = answer(Replied, Reply)
  action failReply: bool = answer(Failed, Fail)

  // The clock passes the deadline. Nothing runs yet.
  action passDeadline: bool = all {
    not(clockPassed),
    transition((s, awaiter, outcome), true, discarded, lastWaker, PassDeadline),
  }

  // The timer runs the reserved decision, which a settled ask and an ended
  // system cancelled. A pending ask learns that its deadline came, and its
  // timeout is on its way.
  action decideTimer: bool = {
    val expires = s.armed == 1 and outcome == Pending and not(discarded)
    all {
      clockPassed,
      not(delivering),
      decided' = (decided or expires),
      delivering' = expires,
      change(({ ...s, armed: 0 }, awaiter, outcome), clockPassed, discarded, lastWaker, DecideTimer),
    }
  }

  // The timeout arrives, and settles the ask unless something else did. With
  // no timeout on its way nothing runs.
  action deliverTimer: bool = all {
    clockPassed,
    decided' = decided,
    delivering' = false,
    change(
      if (delivering and due(knownPassed, discarded, outcome)) settled(s, awaiter, TimedOut) else (s, awaiter, outcome),
      clockPassed,
      discarded,
      lastWaker,
      DeliverTimer,
    ),
  }

  // The asked recipient's system terminates: a pending ask that knows its
  // deadline passed times out, and any other pending ask keeps no deadline.
  action terminate: bool = {
    val ended = { ...s, systemTerminated: true }
    all {
      not(s.systemTerminated),
      if (due(knownPassed, discarded, outcome))
        transition(settled(ended, awaiter, TimedOut), clockPassed, discarded, lastWaker, Terminate)
      else if (outcome == Pending)
        transition(({ ...ended, armed: 0 }, awaiter, outcome), clockPassed, true, lastWaker, Terminate)
      else
        transition((ended, awaiter, outcome), clockPassed, discarded, lastWaker, Terminate),
    }
  }

  // The task drops the future.
  action dropFuture: bool = {
    val released = releaseAwaiter(awaiter)
    all {
      not(s.dropped),
      transition(
        (probes({ ...s, dropped: true }, released._1, NoWaker), released._1, outcome),
        clockPassed,
        discarded,
        lastWaker,
        DropFuture,
      ),
    }
  }

  action step: bool = any {
    pollFirst,
    pollSecond,
    reply,
    failReply,
    passDeadline,
    decideTimer,
    deliverTimer,
    terminate,
    dropFuture,
  }

  // The ask keeps at most one waker: a later poll hands back the waker it
  // replaces (Lean: pending_poll_keeps_latest, release_hands_back_kept).
  val oneWaker: bool = s.first.registered + s.second.registered <= 1

  // A settled ask keeps no waker; a dropped future leaves no
  // waker kept (Lean: nothing_kept_after_settle, nothing_kept_after_release,
  // ready_keeps_nothing).
  val nothingKept: bool =
    (outcome != Pending or s.dropped) implies s.first.registered + s.second.registered == 0

  // A pending ask has its deadline reserved from its start, looked at or not,
  // held or dropped, until the timer takes the reservation to run it or its
  // recipient's system discards the deadline. A settled ask leaves no reservation behind (AskSupport.scala L728, L742-745).
  val reservedWhilePending: bool = s.armed == (if (outcome == Pending and not(discarded) and not(decided)) 1 else 0)

  // The ask's result is decided once, and each waker is woken at most once.
  val settlesOnce: bool = all {
    completions == (if (outcome == Pending) 0 else 1),
    s.first.wakes + s.second.wakes <= completions,
  }

  // A wake comes after the result is recorded and the lock is released: a
  // poll from inside it finds the future ready.
  val wakeSeesResult: bool = s.first.earlyWakes == 0 and s.second.earlyWakes == 0

  pure def woken(r: AwaitState, waker: WakerName): bool =
    (waker == FirstWaker and r.first.wakes >= 1) or (waker == SecondWaker and r.second.wakes >= 1)

  // No lost wakeup: once the ask settles, the waker of a pending last poll
  // of a held future has been woken (Lean: settle_wakes_kept).
  val noLostWakeup: bool =
    (outcome != Pending and s.ready == Pending and lastWaker != NoWaker and not(s.dropped)) implies woken(s, lastWaker)

  // A poll returns the ask's own result, never a wait's limit.
  val readyIsResult: bool = s.ready != Pending implies s.ready == outcome

  // Once the timer has decided and delivered, the ask has settled, even if
  // nobody ever looked at it and whatever came between the two.
  val expiresUnseen: bool = (decided and lastAction == DeliverTimer) implies outcome != Pending

  // An ask whose timer decided keeps that deadline: nothing discards it.
  val decisionHolds: bool = not(decided and discarded)

  // Settling a timed-out ask from poll never delivers pipe_to synchronously on
  // the polling thread (#164).
  val noObserverPipeDelivery: bool = s.observerDeliveries == 0

  val invariant: bool =
    oneWaker and nothingKept and reservedWhilePending and settlesOnce and wakeSeesResult and noLostWakeup and readyIsResult and expiresUnseen and decisionHolds and noObserverPipeDelivery

  // Broken transitions (not connected to `step`) for negative controls.
  action bugSettleKeepsWaker: bool = all {
    outcome == Pending,
    transition(({ ...s, armed: 0 }, awaiter, Replied), clockPassed, discarded, lastWaker, Reply),
  }
  action bugPollKeepsOldWaker: bool = all {
    not(s.dropped),
    outcome == Pending,
    awaiter == Waiting(FirstWaker),
    transition(({ ...s, ready: Pending }, awaiter, outcome), clockPassed, discarded, SecondWaker, PollSecond),
  }
  action bugDropKeepsWaker: bool = all {
    not(s.dropped),
    transition(({ ...s, dropped: true }, awaiter, outcome), clockPassed, discarded, lastWaker, DropFuture),
  }
  // The deadline is reserved by the first look and not by the start (#2408).
  action bugInitReservesNothing: bool = all {
    s' = {
      ready: Pending,
      armed: 0,
      first: unregistered,
      second: unregistered,
      dropped: false,
      systemTerminated: false,
      observerDeliveries: 0,
    },
    outcome' = Pending,
    awaiter' = Idle,
    hasClock' = true,
    clockPassed' = false,
    decided' = false,
    delivering' = false,
    discarded' = false,
    completions' = 0,
    lastWaker' = NoWaker,
    lastAction' = Start,
  }
  // A reply settles the ask and forgets to cancel the reservation.
  action bugReplyForgetsReservation: bool = {
    val woken = settleAwaiter(awaiter)
    all {
      outcome == Pending,
      transition(
        (probes(s, woken._1, woken._2), woken._1, Replied),
        clockPassed,
        discarded,
        lastWaker,
        Reply,
      ),
    }
  }
  action bugWakeBeforeResult: bool = {
    val woken = settleAwaiter(awaiter)
    val after = probes({ ...s, armed: 0 }, woken._1, woken._2)
    all {
      outcome == Pending,
      transition(
        (
          {
            ...after,
            first: { ...after.first, earlyWakes: after.first.earlyWakes + (if (woken._2 == FirstWaker) 1 else 0) },
          },
          woken._1,
          Replied,
        ),
        clockPassed,
        discarded,
        lastWaker,
        Reply,
      ),
    }
  }
  action bugExpiryOverwritesReply: bool = all {
    clockPassed,
    outcome == Replied,
    transition((s, awaiter, TimedOut), clockPassed, discarded, lastWaker, DeliverTimer),
  }
  // The end of the system asks only the clock whether the deadline passed, and
  // so discards one that the timer has decided.
  action bugTerminateForgetsDecision: bool = all {
    not(s.systemTerminated),
    not(due(hasClock and clockPassed, discarded, outcome)),
    outcome == Pending,
    transition(({ ...s, systemTerminated: true, armed: 0 }, awaiter, outcome), clockPassed, true, lastWaker, Terminate),
  }
  action bugPollDeliversOnObserver: bool = {
    val after = poll(s, awaiter, outcome, knownPassed, discarded, FirstWaker)
    all {
      not(s.dropped),
      due(knownPassed, discarded, outcome),
      transition(
        ({ ...after._1, observerDeliveries: after._1.observerDeliveries + 1 }, after._2, after._3),
        clockPassed,
        discarded,
        lastWaker,
        PollFirst,
      ),
    }
  }

  action bugStepSettleKeepsWaker: bool = any { pollFirst, bugSettleKeepsWaker }
  action bugStepPollKeepsOldWaker: bool = any { pollFirst, bugPollKeepsOldWaker, reply }
  action bugStepDropKeepsWaker: bool = any { pollFirst, bugDropKeepsWaker }
  action bugStepReplyForgetsReservation: bool = any { pollFirst, bugReplyForgetsReservation }
  action bugStepWakeBeforeResult: bool = any { pollFirst, bugWakeBeforeResult }
  action bugStepExpiryOverwritesReply: bool = any { reply, pollFirst, passDeadline, bugExpiryOverwritesReply }
  action bugStepTerminateForgetsDecision: bool = any { passDeadline, decideTimer, deliverTimer, bugTerminateForgetsDecision }
  action bugStepPollDeliversOnObserver: bool = any { passDeadline, bugPollDeliversOnObserver }

  run awaitReplyTest = start
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and invariant)
    .then(passDeadline)
    .then(decideTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)

  run awaitFailTest = start
    .then(pollFirst)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Failed and invariant)
    .then(reply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  run awaitExpiryTest = start
    .then(pollFirst)
    .then(passDeadline).expect(outcome == Pending and s.armed == 1 and s.first.wakes == 0 and invariant)
    .then(decideTimer)
    .then(deliverTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)
    .then(reply).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  run lookBeforeTimerTest = start
    .then(pollFirst)
    .then(passDeadline)
    .then(pollFirst).expect(s.ready == TimedOut and s.first.wakes == 1 and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(decideTimer).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  // Matches Pekko v2.0.0: a reply arriving after the deadline clock instant
  // but before the timeout timer runs wins (#140).
  run replyBeforeTimerTest = start
    .then(pollFirst)
    .then(passDeadline)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(decideTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run pollFromAnotherWakerTest = start
    .then(pollFirst)
    .then(pollSecond).expect(s.first.registered == 0 and s.second.registered == 1 and s.armed == 1 and invariant)
    .then(pollSecond).expect(s.second.registered == 1 and invariant)
    .then(reply).expect(s.first.wakes == 0 and s.second.wakes == 1 and s.second.registered == 0 and invariant)
    .then(pollSecond).expect(s.ready == Replied and invariant)

  run dropWhileWaitingTest = start
    .then(pollFirst)
    .then(dropFuture).expect(s.dropped and s.first.registered == 0 and s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 0 and s.armed == 0 and invariant)

  run dropThenExpiryTest = start
    .then(pollFirst)
    .then(dropFuture)
    .then(passDeadline)
    .then(decideTimer)
    .then(deliverTimer).expect(outcome == TimedOut and s.first.wakes == 0 and s.armed == 0 and invariant)

  run replyBeforePollTest = start
    .expect(s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and s.armed == 0 and invariant)

  // Nobody looks at the ask until its reply came late: it has timed out, and
  // the reply changes nothing (#2408).
  run unseenExpiryTest = start
    .then(passDeadline).expect(outcome == Pending and s.armed == 1 and invariant)
    .then(decideTimer)
    .then(deliverTimer).expect(outcome == TimedOut and s.armed == 0 and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and s.first.registered == 0 and invariant)

  // The future is dropped before anyone polls it: the deadline still ends the
  // ask, and releases its reservation.
  run dropUnseenThenExpiryTest = start
    .then(dropFuture).expect(s.dropped and s.armed == 1 and invariant)
    .then(passDeadline)
    .then(decideTimer)
    .then(deliverTimer).expect(outcome == TimedOut and s.armed == 0 and invariant)

  // The first look comes after the deadline and before the timer.
  run lateLookTest = start
    .then(passDeadline)
    .then(pollFirst).expect(outcome == TimedOut and s.ready == TimedOut and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(decideTimer).expect(outcome == TimedOut and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)

  // The reply comes after the deadline and before the timer, which Pekko lets
  // win too: `!` does not read the clock (AskSupport.scala L615-630, #140).
  run lateReplyTest = start
    .then(passDeadline)
    .then(reply).expect(outcome == Replied and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run terminateWhileWaitingTest = start
    .then(pollFirst)
    .then(terminate).expect(outcome == Pending and s.systemTerminated and s.armed == 0 and s.first.registered == 1 and invariant)
    .then(passDeadline)
    .then(decideTimer).expect(outcome == Pending and s.first.wakes == 0 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run terminateThenPollTest = start
    .then(terminate)
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 0 and invariant)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  run expiryThenTerminateTest = start
    .then(pollFirst)
    .then(passDeadline)
    .then(terminate).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  // The timer decides, and the reply comes before the timeout is delivered:
  // the first to complete the promise wins (AskSupport.scala L615-630, L728-741).
  run replyBeforeDeliveryTest = start
    .then(pollFirst)
    .then(passDeadline)
    .then(decideTimer).expect(outcome == Pending and s.armed == 0 and s.first.wakes == 0 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(deliverTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  // Without a wait clock a look cannot tell that the deadline passed: the ask
  // stays pending until the timer decides, and a look knows it from then on.
  run noClockLookTest = startWithoutClock
    .then(pollFirst)
    .then(passDeadline)
    .then(pollFirst).expect(s.ready == Pending and s.armed == 1 and s.first.registered == 1 and invariant)
    .then(decideTimer).expect(outcome == Pending and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and s.first.wakes == 1 and invariant)
    .then(deliverTimer).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  run noClockExpiryTest = startWithoutClock
    .then(pollFirst)
    .then(passDeadline)
    .then(decideTimer)
    .then(deliverTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  // The system ends while the timeout is on its way: the ask times out.
  run noClockTerminateBeforeDeliveryTest = startWithoutClock
    .then(pollFirst)
    .then(passDeadline)
    .then(decideTimer)
    .then(terminate).expect(outcome == TimedOut and s.systemTerminated and s.first.wakes == 1 and invariant)
    .then(deliverTimer).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  // The system ends before the timer decides: the deadline is discarded, as no
  // clock says that it passed.
  run noClockTerminateBeforeTimerTest = startWithoutClock
    .then(pollFirst)
    .then(passDeadline)
    .then(terminate).expect(outcome == Pending and s.armed == 0 and s.first.registered == 1 and invariant)
    .then(decideTimer).expect(outcome == Pending and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  // Negative controls: each broken transition violates `invariant`.
  run settleKeepsWakerViolatesInvariantTest = start
    .then(pollFirst)
    .then(bugSettleKeepsWaker).expect(s.first.registered == 1 and s.first.wakes == 0 and not(invariant))

  run pollKeepsOldWakerViolatesInvariantTest = start
    .then(pollFirst)
    .then(bugPollKeepsOldWaker)
    .then(reply).expect(s.second.wakes == 0 and not(invariant))

  run dropKeepsWakerViolatesInvariantTest = start
    .then(pollFirst)
    .then(bugDropKeepsWaker).expect(s.dropped and s.first.registered == 1 and not(invariant))

  // Reserved only by a look: the ask nobody looks at outlives its deadline,
  // and a late reply completes it.
  run armedOnlyOnLookViolatesInvariantTest = bugInitReservesNothing
    .expect(not(reservedWhilePending) and not(invariant))
    .then(passDeadline)
    .then(decideTimer).expect(outcome == Pending and not(decided))
    .then(reply).expect(outcome == Replied)

  run replyForgetsReservationViolatesInvariantTest = start
    .then(bugReplyForgetsReservation).expect(outcome == Replied and s.armed == 1 and not(reservedWhilePending) and not(invariant))

  // The deadline is discarded while its timeout is on its way: the timeout
  // finds nothing to end, and the ask stays pending for ever.
  run terminateForgetsDecisionViolatesInvariantTest = startWithoutClock
    .then(passDeadline)
    .then(decideTimer)
    .then(bugTerminateForgetsDecision).expect(not(decisionHolds) and not(invariant))
    .then(deliverTimer).expect(outcome == Pending and not(expiresUnseen))

  run wakeBeforeResultViolatesInvariantTest = start
    .then(pollFirst)
    .then(bugWakeBeforeResult).expect(s.first.wakes == 1 and s.first.earlyWakes == 1 and not(invariant))

  run expiryOverwritesReplyViolatesInvariantTest = start
    .then(reply)
    .then(pollFirst).expect(s.ready == Replied and invariant)
    .then(passDeadline)
    .then(bugExpiryOverwritesReply).expect(outcome == TimedOut and not(invariant))

  run pollDeliversOnObserverViolatesInvariantTest = start
    .then(passDeadline)
    .then(bugPollDeliversOnObserver).expect(outcome == TimedOut and s.observerDeliveries == 1 and not(invariant))
}
