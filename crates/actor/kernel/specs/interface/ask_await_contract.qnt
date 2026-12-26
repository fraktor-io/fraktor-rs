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
// PromiseActorRef.apply reserves the deadline on the scheduler of the asked
// recipient's system before the question is built or sent, so it runs with
// nobody waiting (AskSupport.scala L379, L717-747, scheduleOnce at L728),
// running in place on the scheduler's thread like ExecutionContext.parasitic
// (AskSupport.scala L737, #2475). Whatever completes the future, a reply or
// the timeout, cancels the reservation (onComplete, L742-745). Dropping the
// Future cancels nothing. A reply after the timeout ran finds the future
// completed and goes to dead letters (L626-628). Closing the asked recipient's
// system closes its scheduler and drops the pending timeout without running it
// (LightArrayRevolverScheduler.scala L188-210), so an ask that is pending then
// never expires, and a later reply still completes it. A callback on the
// Future (onComplete) runs once, after the result is set, and sees it.
//
// The rest is the Rust path, which Pekko has no counterpart of: the future is
// polled, keeps the waker of its last pending poll, and wakes it once when
// the ask settles. A poll never reads the clock and never expires the ask
// (#2475): only the asked system's scheduler ends it at its deadline. A poll
// never touches the reservation of a pending ask (#2408). The waker is woken
// after the result is recorded and the ask's lock is released: a waker that
// polls the future again from inside its wake (re-entry) finds it ready.
// Dropping the future lets go of its waker and leaves the ask and its deadline
// running. The clock passing the deadline and the scheduler running its
// reserved task (`armed`) are two steps. Between the two, a reply still wins,
// matching Pekko's PromiseActorRef.! (AskSupport.scala L615-630) racing
// against the timeout callback (L728-741) (#140), and a poll leaves the ask
// pending (#2475). Any piped recipient delivery is dispatched asynchronously
// on its dispatcher (`PipeToSupport.scala` L31-36, #164, #2609) rather than
// synchronously on the polling thread (`observerDeliveries == 0`).
//
// The pending poll always keeps its new waker in place of the old one, which
// it hands back, without comparing them with will_wake: the copy of the waker
// is made before the lock is taken, so a comparison would save nothing.
//
// A waker is code the ask does not own and may panic in its wake. The ask
// absorbs the panic (wake_all), so a wake completes in the model; the
// replay's second waker panics, which pollFromAnotherWakerTest wakes.
module ask_await {
  import ask_types.* from "./ask_start_contract"

  type Action =
    Start | PollFirst | PollSecond | Reply | Fail | PassDeadline | RunTimer | Terminate | DropFuture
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
    // The ask's deadline tasks reserved on the scheduler, neither run nor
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
  // The deadline has passed on the system's clock.
  var clockPassed: bool
  // The asked recipient's system closed its scheduler and discarded the deadline.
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

  // The ask settles with `result`: its deadline stops, and its waiting waker
  // is woken once.
  pure def settled(r: AwaitState, a: Awaiter, result: Outcome): (AwaitState, Awaiter, Outcome) = {
    val woken = settleAwaiter(a)
    (probes({ ...r, armed: 0 }, woken._1, woken._2), woken._1, result)
  }

  // The ask starts: its deadline is reserved on the asked system's scheduler
  // before the question is sent (AskSupport.scala L728), whether or not anyone
  // will look at the ask.
  action init: bool = all {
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

  // The task polls the future with `waker`. A poll never checks the clock and
  // never expires the ask (#2475); a pending ask keeps the waker.
  pure def poll(
    r: AwaitState,
    a: Awaiter,
    result: Outcome,
    waker: WakerName,
  ): (AwaitState, Awaiter, Outcome) = {
    val stepped = pollAwaiter(a, waker)
    match stepped._2 {
      | Ready(_) => ({ ...probes(r, stepped._1, NoWaker), ready: result }, stepped._1, result)
      | PendingStep(_) => ({ ...probes(r, stepped._1, NoWaker), ready: Pending }, stepped._1, result)
    }
  }

  action pollWith(waker: WakerName, label: Action): bool = {
    val after = poll(s, awaiter, outcome, waker)
    all {
      not(s.dropped),
      transition(after, clockPassed, discarded, if (after._1.ready == Pending) waker else lastWaker, label),
    }
  }
  action pollFirst: bool = pollWith(FirstWaker, PollFirst)
  action pollSecond: bool = pollWith(SecondWaker, PollSecond)

  // The recipient replies, or fails with Status.Failure. Matching Pekko's
  // PromiseActorRef.! (AskSupport.scala L615-630), a reply arriving before
  // the scheduler runs the timeout completes the ask even if the clock has
  // passed the deadline; one after the ask settled changes nothing.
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

  // The system's clock passes the deadline. The scheduler has not ticked yet.
  action passDeadline: bool = all {
    not(clockPassed),
    transition((s, awaiter, outcome), true, discarded, lastWaker, PassDeadline),
  }

  // The asked system's scheduler ticks and runs the reserved timeout task in
  // place (AskSupport.scala L728-741), settling a pending ask unless the task
  // was cancelled or discarded when the system terminated.
  action runTimer: bool = all {
    clockPassed,
    transition(
      if (s.armed == 1 and outcome == Pending and not(discarded)) settled(s, awaiter, TimedOut)
      else (s, awaiter, outcome),
      clockPassed,
      discarded,
      lastWaker,
      RunTimer,
    ),
  }

  // The asked recipient's system terminates: its scheduler closes and drops
  // pending timeout tasks without running them (LightArrayRevolverScheduler.scala
  // L188-210), so a pending ask never expires from termination.
  action terminate: bool = {
    val ended = { ...s, systemTerminated: true }
    all {
      not(s.systemTerminated),
      if (outcome == Pending)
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
    runTimer,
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
  // held or dropped, until the scheduler runs it or its recipient's system
  // closes the scheduler. A settled ask leaves no reservation behind
  // (AskSupport.scala L728, L742-745).
  val reservedWhilePending: bool = s.armed == (if (outcome == Pending and not(discarded)) 1 else 0)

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

  // Once the scheduler runs after the deadline without the system closing,
  // the ask has settled, even if nobody ever looked at it.
  val expiresUnseen: bool = (lastAction == RunTimer and not(discarded)) implies outcome != Pending

  // A poll never expires an ask or delivers pipe_to synchronously on the
  // polling thread (#164, #2475).
  val noObserverPipeDelivery: bool = s.observerDeliveries == 0

  // The outcomes of an ask that has started and sent its question. ask_start
  // and explicit_ask have the others.
  pure def reaches(result: Outcome): bool =
    match result {
      | NotAsked => false
      | Pending => true
      | Replied => true
      | RepliedInFactory => false
      | Failed => true
      | RecipientTerminated => false
      | NotSent => false
      | TimedOut => true
      | TimedOutUnnamed => false
      | Refused => false
      | FactoryPanicked => false
      | NoReplyRecipient => false
      | UnsupportedRecipient => false
    }

  val startedOutcomes: bool = reaches(outcome) and reaches(s.ready)

  val invariant: bool =
    startedOutcomes and oneWaker and nothingKept and reservedWhilePending and settlesOnce and wakeSeesResult and noLostWakeup and readyIsResult and expiresUnseen and noObserverPipeDelivery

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
    clockPassed' = false,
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
    transition((s, awaiter, TimedOut), clockPassed, discarded, lastWaker, RunTimer),
  }
  // #2475: a poll after the clock passed expires the ask before the scheduler runs.
  action bugLookExpiresAsk: bool = {
    val exp = settled(s, awaiter, TimedOut)
    all {
      not(s.dropped),
      clockPassed,
      outcome == Pending,
      transition(
        ({ ...exp._1, ready: TimedOut, observerDeliveries: exp._1.observerDeliveries + 1 }, exp._2, exp._3),
        clockPassed,
        discarded,
        lastWaker,
        PollFirst,
      ),
    }
  }

  run awaitReplyTest = init
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and s.first.registered == 0 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and invariant)
    .then(passDeadline)
    .then(runTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)

  run awaitFailTest = init
    .then(pollFirst)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Failed and invariant)
    .then(reply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  run awaitExpiryTest = init
    .then(pollFirst)
    .then(passDeadline).expect(outcome == Pending and s.armed == 1 and s.first.wakes == 0 and invariant)
    .then(runTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)
    .then(reply).expect(outcome == TimedOut and s.first.wakes == 1 and invariant)

  // #2475: polling after the clock passed but before the scheduler runs leaves
  // the ask pending; only the scheduler's task expires it.
  run lookBeforeTimerTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(pollFirst).expect(s.ready == Pending and s.first.wakes == 0 and s.first.registered == 1 and s.armed == 1 and invariant)
    .then(runTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and invariant)

  // Matches Pekko v2.0.0: a reply arriving after the deadline clock instant
  // but before the timeout timer runs wins (#140).
  run replyBeforeTimerTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(runTimer).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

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
    .then(runTimer).expect(outcome == TimedOut and s.first.wakes == 0 and s.armed == 0 and invariant)

  run replyBeforePollTest = init
    .expect(s.armed == 1 and invariant)
    .then(reply).expect(outcome == Replied and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and s.first.registered == 0 and s.armed == 0 and invariant)

  // Nobody looks at the ask until its reply came late: it has timed out, and
  // the reply changes nothing (#2408).
  run unseenExpiryTest = init
    .then(passDeadline).expect(outcome == Pending and s.armed == 1 and invariant)
    .then(runTimer).expect(outcome == TimedOut and s.armed == 0 and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)
    .then(pollFirst).expect(s.ready == TimedOut and s.first.registered == 0 and invariant)

  // The future is dropped before anyone polls it: the deadline still ends the
  // ask, and releases its reservation.
  run dropUnseenThenExpiryTest = init
    .then(dropFuture).expect(s.dropped and s.armed == 1 and invariant)
    .then(passDeadline)
    .then(runTimer).expect(outcome == TimedOut and s.armed == 0 and invariant)

  // The first look comes after the deadline and before the scheduler ticks:
  // the ask stays pending until the scheduler runs (#2475).
  run lateLookTest = init
    .then(passDeadline)
    .then(pollFirst).expect(outcome == Pending and s.ready == Pending and s.first.registered == 1 and s.armed == 1 and invariant)
    .then(runTimer).expect(outcome == TimedOut and s.first.wakes == 1 and s.armed == 0 and invariant)
    .then(reply).expect(outcome == TimedOut and invariant)

  // The reply comes after the deadline and before the timer, which Pekko lets
  // win too: `!` does not read the clock (AskSupport.scala L615-630, #140).
  run lateReplyTest = init
    .then(passDeadline)
    .then(reply).expect(outcome == Replied and s.armed == 0 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run terminateWhileWaitingTest = init
    .then(pollFirst)
    .then(terminate).expect(outcome == Pending and s.systemTerminated and s.armed == 0 and s.first.registered == 1 and invariant)
    .then(passDeadline)
    .then(runTimer).expect(outcome == Pending and s.first.wakes == 0 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

  run terminateThenPollTest = init
    .then(terminate)
    .then(pollFirst).expect(s.ready == Pending and s.first.registered == 1 and s.armed == 0 and invariant)
    .then(failReply).expect(outcome == Failed and s.first.wakes == 1 and invariant)

  // The system terminates after the clock passed but before the scheduler
  // ran: closing the scheduler discards the pending timeout task (#2475).
  run terminateAfterDeadlineBeforeTimerTest = init
    .then(pollFirst)
    .then(passDeadline)
    .then(terminate).expect(outcome == Pending and s.systemTerminated and s.armed == 0 and s.first.registered == 1 and invariant)
    .then(runTimer).expect(outcome == Pending and s.first.wakes == 0 and invariant)
    .then(reply).expect(outcome == Replied and s.first.wakes == 1 and invariant)
    .then(pollFirst).expect(s.ready == Replied and invariant)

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

  // Reserved only by a look: the ask nobody looks at outlives its deadline,
  // and a late reply completes it.
  run armedOnlyOnLookViolatesInvariantTest = bugInitReservesNothing
    .expect(not(reservedWhilePending) and not(invariant))
    .then(passDeadline)
    .then(runTimer).expect(outcome == Pending)
    .then(reply).expect(outcome == Replied)

  run replyForgetsReservationViolatesInvariantTest = init
    .then(bugReplyForgetsReservation).expect(outcome == Replied and s.armed == 1 and not(reservedWhilePending) and not(invariant))

  run wakeBeforeResultViolatesInvariantTest = init
    .then(pollFirst)
    .then(bugWakeBeforeResult).expect(s.first.wakes == 1 and s.first.earlyWakes == 1 and not(invariant))

  run expiryOverwritesReplyViolatesInvariantTest = init
    .then(reply)
    .then(pollFirst).expect(s.ready == Replied and invariant)
    .then(passDeadline)
    .then(bugExpiryOverwritesReply).expect(outcome == TimedOut and not(invariant))

  run lookExpiresAskViolatesInvariantTest = init
    .then(passDeadline)
    .then(bugLookExpiresAsk).expect(outcome == TimedOut and s.observerDeliveries == 1 and not(invariant))
}
