// One ask with a deadline from outside the actor system, to a recipient that
// replies only when told to, awaited by one task through `.await` (#2449).
// The task polls the ask's future with one of two wakers, so that a later
// poll can come from another waker, as when the future moves to another task.
// Each action ends after what it sends has arrived.
//
// Pekko's ask returns a Future that completes once: with the first reply (a
// normal value, Status.Success, or Status.Failure, AskSupport.scala L621-629),
// or with AskTimeoutException at its deadline, which the scheduler runs with
// nobody waiting (AskSupport.scala L727-745). A reply after the deadline finds
// the future completed and goes to dead letters (L626-628). The timeout rides
// on the scheduler of the asked recipient's system (L379, L725), whose close
// drops it without running it (LightArrayRevolverScheduler.scala L188-210), so
// an ask that is pending then never expires, and a later reply still
// completes it. A callback on the Future (onComplete) runs once, after the
// result is set, and sees it.
//
// The rest is the Rust path, which Pekko has no counterpart of: the future is
// polled, keeps the waker of its last pending poll, and wakes it once when
// the ask settles. A poll looks at the ask, so a deadline that passed with
// nobody looking settles the ask as timed out at that poll. A pending poll
// arms the deadline, so that it expires with nobody else looking. The waker
// is woken after the result is recorded and the ask's lock is released: a
// waker that polls the future again from inside its wake (re-entry) finds it
// ready. Dropping the future lets go of its waker and leaves the ask and its
// deadline running. The clock passing the deadline and the timer running its
// armed decision are two steps: between them a poll or a reply settles the
// ask as timed out, which stops the decision, and a poll that settles it
// wakes its own task from inside that poll while dispatching any piped
// recipient delivery asynchronously on the dispatcher (`PipeToSupport.scala`
// L31-36, #164) rather than synchronously on the polling thread
// (`observerDeliveries == 0`). A reply in that window differs
// from Pekko: PromiseActorRef.! does not read the clock (AskSupport.scala
// L615-630), so a reply that completes the promise before the timeout's
// callback (L728-741) wins there. fraktor decides by the deadline's time
// (AskSink::deliver), an existing difference tracked by #2658.
//
// The pending poll always keeps its new waker in place of the old one, which
// it hands back, without comparing them with will_wake: the copy of the waker
// is made before the lock is taken, so a comparison would save nothing.
//
// A waker is code the ask does not own and may panic in its wake. The ask
// absorbs the panic (wake_all), so a wake completes in the model; the replay's
// second waker panics, which pollFromAnotherWakerTest wakes.
module ask_await {
  type Outcome = Pending | Replied | Failed | TimedOut
  type Action = Start | PollFirst | PollSecond | Reply | Fail | PassDeadline | FireTimer | Terminate | DropFuture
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
    // The ask's deadline decisions armed and not run.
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
  // The clock has passed the deadline.
  var clockPassed: bool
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

  // The ask settles with `result`: its deadline stops, and its waiting waker
  // is woken once.
  pure def settled(r: AwaitState, a: Awaiter, result: Outcome): (AwaitState, Awaiter, Outcome) = {
    val woken = settleAwaiter(a)
    (probes({ ...r, armed: 0 }, woken._1, woken._2), woken._1, result)
  }

  action init: bool = all {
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
    clockPassed' = false,
    discarded' = false,
    completions' = 0,
    lastWaker' = NoWaker,
    lastAction' = Start,
  }

  action transition(
    after: (AwaitState, Awaiter, Outcome),
    passed: bool,
    gone: bool,
    waker: WakerName,
    label: Action,
  ): bool = all {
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
  // ask keeps the waker and arms its deadline.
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
          { ...probes(looked._1, stepped._1, NoWaker), ready: Pending, armed: if (gone) 0 else 1 },
          stepped._1,
          looked._3,
        )
    }
  }

  action pollWith(waker: WakerName, label: Action): bool = {
    val after = poll(s, awaiter, outcome, clockPassed, discarded, waker)
    all {
      not(s.dropped),
      transition(after, clockPassed, discarded, if (after._1.ready == Pending) waker else lastWaker, label),
    }
  }
  action pollFirst: bool = pollWith(FirstWaker, PollFirst)
  action pollSecond: bool = pollWith(SecondWaker, PollSecond)

  // The recipient replies, or fails with Status.Failure. A reply after the
  // deadline finds the ask timed out; one after the ask settled changes
  // nothing.
  action answer(result: Outcome, label: Action): bool =
    transition(
      if (outcome != Pending) (s, awaiter, outcome)
      else settled(s, awaiter, if (due(clockPassed, discarded, outcome)) TimedOut else result),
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

  // The timer runs the armed deadline decision, which a settled ask stopped.
  action fireTimer: bool = all {
    clockPassed,
    transition(
      if (s.armed == 1 and due(clockPassed, discarded, outcome)) settled(s, awaiter, TimedOut) else (s, awaiter, outcome),
      clockPassed,
      discarded,
      lastWaker,
      FireTimer,
    ),
  }

  // The asked recipient's system terminates: a pending ask past its deadline
  // times out, and any other pending ask keeps no deadline.
  action terminate: bool = {
    val ended = { ...s, systemTerminated: true }
    all {
      not(s.systemTerminated),
      if (due(clockPassed, discarded, outcome))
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

  action step: bool = any { pollFirst, pollSecond, reply, failReply, passDeadline, fireTimer, terminate, dropFuture }

  // The ask keeps at most one waker: a later poll hands back the waker it
  // replaces (Lean: pending_poll_keeps_latest, release_hands_back_kept).
  val oneWaker: bool = s.first.registered + s.second.registered <= 1

  // A settled ask keeps no waker and no deadline; a dropped future leaves no
  // waker kept (Lean: nothing_kept_after_settle, nothing_kept_after_release,
  // ready_keeps_nothing).
  val nothingKept: bool = all {
    (outcome != Pending or s.dropped) implies s.first.registered + s.second.registered == 0,
    outcome != Pending implies s.armed == 0,
  }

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

  // Once the timer has run, an awaited ask whose deadline has passed has
  // settled, with nobody else looking at it.
  val awaitedExpires: bool =
    (lastAction == FireTimer and not(discarded) and lastWaker != NoWaker) implies outcome != Pending

  // Settling a timed-out ask from poll never delivers pipe_to synchronously on
  // the polling thread (#164).
  val noObserverPipeDelivery: bool = s.observerDeliveries == 0

  val invariant: bool =
    oneWaker and nothingKept and settlesOnce and wakeSeesResult and noLostWakeup and readyIsResult and awaitedExpires and noObserverPipeDelivery

  // Broken transitions (not connected to `step`) for negative controls.
  action bugSettleKeepsWaker: bool = all {
    outcome == Pending,
    transition(({ ...s, armed: 0 }, awaiter, Replied), clockPassed, discarded, lastWaker, Reply),
  }
  action bugPollKeepsOldWaker: bool = all {
    not(s.dropped),
    outcome == Pending,
    awaiter == Waiting(FirstWaker),
    transition(({ ...s, ready: Pending, armed: 1 }, awaiter, outcome), clockPassed, discarded, SecondWaker, PollSecond),
  }
  action bugDropKeepsWaker: bool = all {
    not(s.dropped),
    transition(({ ...s, dropped: true }, awaiter, outcome), clockPassed, discarded, lastWaker, DropFuture),
  }
  action bugPollLeavesDeadline: bool = {
    val stepped = pollAwaiter(awaiter, FirstWaker)
    all {
      not(s.dropped),
      outcome == Pending,
      not(clockPassed),
      transition(
        ({ ...probes(s, stepped._1, NoWaker), ready: Pending }, stepped._1, outcome),
        clockPassed,
        discarded,
        FirstWaker,
        PollFirst,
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
    transition((s, awaiter, TimedOut), clockPassed, discarded, lastWaker, FireTimer),
  }
  action bugPollDeliversOnObserver: bool = {
    val after = poll(s, awaiter, outcome, clockPassed, discarded, FirstWaker)
    all {
      not(s.dropped),
      due(clockPassed, discarded, outcome),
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
  action bugStepPollLeavesDeadline: bool = any { bugPollLeavesDeadline, passDeadline, fireTimer }
  action bugStepWakeBeforeResult: bool = any { pollFirst, bugWakeBeforeResult }
  action bugStepExpiryOverwritesReply: bool = any { reply, pollFirst, passDeadline, bugExpiryOverwritesReply }
  action bugStepPollDeliversOnObserver: bool = any { passDeadline, bugPollDeliversOnObserver }

  run awaitReplyTest = init
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and invariant)
    .then(passDeadline)
    .then(fireTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)

  run awaitFailTest = init
    .then(pollFirst)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Failed and invariant)
    .then(reply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  run awaitExpiryTest = init
    .then(pollFirst)
    .then(passDeadline).expect(outcome == Pending and s.armed == 1 and s.first.wakes == 0 and invariant)
    .then(fireTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)
    .then(reply).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  run lookBeforeTimerTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(pollFirst).expect(s.ready == TimedOut and s.first.wakes == 1 and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(fireTimer).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  // fraktor's existing behavior, not Pekko's: Pekko can take this reply
  // (#2658).
  run replyBeforeTimerTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(reply).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(fireTimer).expect(s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  run pollFromAnotherWakerTest = init
    .then(pollFirst)
    .then(pollSecond).expect(s.first.registered == 0 and s.second.registered == 1 and s.armed == 1 and invariant)
    .then(pollSecond).expect(s.second.registered == 1 and invariant)
    .then(reply).expect(s.first.wakes == 0 and s.second.wakes == 1 and s.second.registered == 0 and invariant)
    .then(pollSecond).expect(s.ready == Replied and invariant)

  run dropWhileWaitingTest = init
    .then(pollFirst)
    .then(dropFuture).expect(s.dropped and s.first.registered == 0 and s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 0 and s.armed == 0 and invariant)

  run dropThenExpiryTest = init
    .then(pollFirst)
    .then(dropFuture)
    .then(passDeadline)
    .then(fireTimer).expect(outcome == TimedOut and s.first.wakes == 0 and s.armed == 0 and invariant)

  run replyBeforePollTest = init
    .then(reply).expect(outcome == Replied and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and s.armed == 0 and invariant)

  run lateLookTest = init
    .then(passDeadline)
    .then(fireTimer).expect(outcome == Pending and s.armed == 0 and invariant)
    .then(pollFirst).expect(outcome == TimedOut and s.ready == TimedOut and s.first.registered == 0 and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)

  run lateReplyTest = init
    .then(passDeadline)
    .then(reply).expect(outcome == TimedOut and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  run terminateWhileWaitingTest = init
    .then(pollFirst)
    .then(terminate).expect(outcome == Pending and s.systemTerminated and s.armed == 0 and s.first.registered == 1 and invariant)
    .then(passDeadline)
    .then(fireTimer).expect(outcome == Pending and s.first.wakes == 0 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run terminateThenPollTest = init
    .then(terminate)
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 0 and invariant)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  run expiryThenTerminateTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(terminate).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  // Negative controls: each broken transition violates `invariant`.
  run settleKeepsWakerViolatesInvariantTest = init
    .then(pollFirst)
    .then(bugSettleKeepsWaker).expect(s.first.registered == 1 and s.first.wakes == 0 and not(invariant))

  run pollKeepsOldWakerViolatesInvariantTest = init
    .then(pollFirst)
    .then(bugPollKeepsOldWaker)
    .then(reply).expect(s.second.wakes == 0 and not(invariant))

  run dropKeepsWakerViolatesInvariantTest = init
    .then(pollFirst)
    .then(bugDropKeepsWaker).expect(s.dropped and s.first.registered == 1 and not(invariant))

  run pollLeavesDeadlineViolatesInvariantTest = init
    .then(bugPollLeavesDeadline).expect(s.armed == 0 and invariant)
    .then(passDeadline)
    .then(fireTimer).expect(outcome == Pending and not(invariant))

  run wakeBeforeResultViolatesInvariantTest = init
    .then(pollFirst)
    .then(bugWakeBeforeResult).expect(s.first.wakes == 1 and s.first.earlyWakes == 1 and not(invariant))

  run expiryOverwritesReplyViolatesInvariantTest = init
    .then(reply)
    .then(pollFirst).expect(s.ready == Replied and invariant)
    .then(passDeadline)
    .then(bugExpiryOverwritesReply).expect(outcome == TimedOut and not(invariant))

  run pollDeliversOnObserverViolatesInvariantTest = init
    .then(passDeadline)
    .then(bugPollDeliversOnObserver).expect(outcome == TimedOut and s.observerDeliveries == 1 and not(invariant))
}
