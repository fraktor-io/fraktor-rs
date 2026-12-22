// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Model of `EmbassyWakeSignal`, `EmbassyBoundary`, and `EmbassyClock`
// (crates/fraktor-actor-adaptor-embassy, #2063).
//
// Captures:
// - Multi-waiter `EmbassyWakeSignal` (two concurrent wait slots with disjoint
//   timer tokens, early-raise preservation, timer cancellation on completion
//   or drop, and stale/late callback rejection).
// - Bounded ISR-safe `EmbassyBoundary` queue (`try_post` backpressure without
//   counting silent drops, `post` overflow counting, `poll`, and `close`
//   notifying the wake signal).
// - Monotonic `EmbassyClock` advancing in lockstep with `EmbassyHost::now`
//   and `EmbassyBoundary::monotonic_time`.
module embassy_host_signal {
  pure val MaxTokens = 4
  pure val BoundaryCap = 2
  pure val MaxClockTicks = 6

  var mutantMode: str
  var raised: bool
  var waiting0: bool
  var limited0: bool
  var token0: int
  var registered0: bool
  var fired0: bool
  var waiting1: bool
  var limited1: bool
  var token1: int
  var registered1: bool
  var fired1: bool
  var nextToken: int
  var armed: Set[int]
  var completed: int
  var wakes: int
  var ignored: int
  var queueLen: int
  var droppedEnvelopes: int
  var tryPostRejected: int
  var closed: bool
  var clockTicks: int
  var lastAction: str

  action initWith(mode: str): bool = all {
    mutantMode' = mode,
    raised' = false,
    waiting0' = false,
    limited0' = false,
    token0' = -1,
    registered0' = false,
    fired0' = false,
    waiting1' = false,
    limited1' = false,
    token1' = -1,
    registered1' = false,
    fired1' = false,
    nextToken' = 0,
    armed' = Set(),
    completed' = 0,
    wakes' = 0,
    ignored' = 0,
    queueLen' = 0,
    droppedEnvelopes' = 0,
    tryPostRejected' = 0,
    closed' = false,
    clockTicks' = 0,
    lastAction' = "init",
  }

  action init = initWith("fixed")
  action initLosesEarlyRaise = initWith("losesEarlyRaise")
  action initKeepsEndedTimer = initWith("keepsEndedTimer")
  action initWakesDroppedWait = initWith("wakesDroppedWait")
  action initCountsTryPostAsDrop = initWith("countsTryPostAsDrop")

  def wakesOnNotify: int =
    (if (registered0) 1 else 0) + (if (registered1) 1 else 0)

  def nextRaisedOnNotify: bool =
    if (mutantMode == "losesEarlyRaise" and not(registered0) and not(registered1)) raised else true

  def clearArmed(t: int): Set[int] =
    if (t >= 0 and mutantMode != "keepsEndedTimer") armed.exclude(Set(t)) else armed

  action notifyStep = all {
    mutantMode' = mutantMode,
    raised' = nextRaisedOnNotify,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = false,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = false,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes + wakesOnNotify,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "notifyStep",
  }

  action beginWait0Limited = all {
    not(waiting0),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = true,
    limited0' = true,
    token0' = -1,
    registered0' = registered0,
    fired0' = false,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "beginWait0Limited",
  }

  action beginWait0Unlimited = all {
    not(waiting0),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = true,
    limited0' = false,
    token0' = -1,
    registered0' = registered0,
    fired0' = false,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "beginWait0Unlimited",
  }

  action beginWait1Limited = all {
    not(waiting1),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = true,
    limited1' = true,
    token1' = -1,
    registered1' = registered1,
    fired1' = false,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "beginWait1Limited",
  }

  action beginWait1Unlimited = all {
    not(waiting1),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = true,
    limited1' = false,
    token1' = -1,
    registered1' = registered1,
    fired1' = false,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "beginWait1Unlimited",
  }

  action pollWait0 = all {
    waiting0,
    val done = raised or fired0
    val needsArm = not(done) and token0 < 0 and limited0
    all {
      needsArm implies nextToken < MaxTokens,
      mutantMode' = mutantMode,
      raised' = if (raised) false else raised,
      waiting0' = not(done),
      limited0' = if (done) false else limited0,
      token0' = if (done) -1 else if (needsArm) nextToken else token0,
      registered0' = not(done),
      fired0' = if (done) false else fired0,
      waiting1' = waiting1,
      limited1' = limited1,
      token1' = token1,
      registered1' = registered1,
      fired1' = fired1,
      nextToken' = if (needsArm) nextToken + 1 else nextToken,
      armed' = if (done) clearArmed(token0) else if (needsArm) armed.union(Set(nextToken)) else armed,
      completed' = if (done) completed + 1 else completed,
      wakes' = wakes,
      ignored' = ignored,
      queueLen' = queueLen,
      droppedEnvelopes' = droppedEnvelopes,
      tryPostRejected' = tryPostRejected,
      closed' = closed,
      clockTicks' = clockTicks,
      lastAction' = "pollWait0",
    }
  }

  action pollWait1 = all {
    waiting1,
    val done = raised or fired1
    val needsArm = not(done) and token1 < 0 and limited1
    all {
      needsArm implies nextToken < MaxTokens,
      mutantMode' = mutantMode,
      raised' = if (raised) false else raised,
      waiting0' = waiting0,
      limited0' = limited0,
      token0' = token0,
      registered0' = registered0,
      fired0' = fired0,
      waiting1' = not(done),
      limited1' = if (done) false else limited1,
      token1' = if (done) -1 else if (needsArm) nextToken else token1,
      registered1' = not(done),
      fired1' = if (done) false else fired1,
      nextToken' = if (needsArm) nextToken + 1 else nextToken,
      armed' = if (done) clearArmed(token1) else if (needsArm) armed.union(Set(nextToken)) else armed,
      completed' = if (done) completed + 1 else completed,
      wakes' = wakes,
      ignored' = ignored,
      queueLen' = queueLen,
      droppedEnvelopes' = droppedEnvelopes,
      tryPostRejected' = tryPostRejected,
      closed' = closed,
      clockTicks' = clockTicks,
      lastAction' = "pollWait1",
    }
  }

  action dropWait0 = all {
    waiting0,
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = false,
    limited0' = false,
    token0' = -1,
    registered0' = if (mutantMode == "wakesDroppedWait") registered0 else false,
    fired0' = false,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = if (fired0) armed else clearArmed(token0),
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "dropWait0",
  }

  action dropWait1 = all {
    waiting1,
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = false,
    limited1' = false,
    token1' = -1,
    registered1' = if (mutantMode == "wakesDroppedWait") registered1 else false,
    fired1' = false,
    nextToken' = nextToken,
    armed' = if (fired1) armed else clearArmed(token1),
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "dropWait1",
  }

  action fireTimer0 = all {
    waiting0,
    token0 >= 0,
    armed.contains(token0),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = false,
    fired0' = true,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed.exclude(Set(token0)),
    completed' = completed,
    wakes' = if (registered0) wakes + 1 else wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "fireTimer0",
  }

  action fireTimer1 = all {
    waiting1,
    token1 >= 0,
    armed.contains(token1),
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = false,
    fired1' = true,
    nextToken' = nextToken,
    armed' = armed.exclude(Set(token1)),
    completed' = completed,
    wakes' = if (registered1) wakes + 1 else wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "fireTimer1",
  }

  action lateTimerCallback = all {
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored + 1,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "lateTimerCallback",
  }

  action boundaryTryPostStep =
    val accepted = not(closed) and queueLen < BoundaryCap
    val fullWhileOpen = not(closed) and queueLen >= BoundaryCap
    all {
      mutantMode' = mutantMode,
      raised' = if (accepted) nextRaisedOnNotify else raised,
      waiting0' = waiting0,
      limited0' = limited0,
      token0' = token0,
      registered0' = if (accepted) false else registered0,
      fired0' = fired0,
      waiting1' = waiting1,
      limited1' = limited1,
      token1' = token1,
      registered1' = if (accepted) false else registered1,
      fired1' = fired1,
      nextToken' = nextToken,
      armed' = armed,
      completed' = completed,
      wakes' = if (accepted) wakes + wakesOnNotify else wakes,
      ignored' = ignored,
      queueLen' = if (accepted) queueLen + 1 else queueLen,
      droppedEnvelopes' =
        if (fullWhileOpen and mutantMode == "countsTryPostAsDrop") droppedEnvelopes + 1 else droppedEnvelopes,
      tryPostRejected' = if (accepted) tryPostRejected else tryPostRejected + 1,
      closed' = closed,
      clockTicks' = clockTicks,
      lastAction' = "boundaryTryPostStep",
    }

  action boundaryPostStep =
    val accepted = not(closed) and queueLen < BoundaryCap
    val overflow = not(closed) and queueLen >= BoundaryCap
    all {
      mutantMode' = mutantMode,
      raised' = if (accepted) nextRaisedOnNotify else raised,
      waiting0' = waiting0,
      limited0' = limited0,
      token0' = token0,
      registered0' = if (accepted) false else registered0,
      fired0' = fired0,
      waiting1' = waiting1,
      limited1' = limited1,
      token1' = token1,
      registered1' = if (accepted) false else registered1,
      fired1' = fired1,
      nextToken' = nextToken,
      armed' = armed,
      completed' = completed,
      wakes' = if (accepted) wakes + wakesOnNotify else wakes,
      ignored' = ignored,
      queueLen' = if (accepted) queueLen + 1 else queueLen,
      droppedEnvelopes' = if (overflow) droppedEnvelopes + 1 else droppedEnvelopes,
      tryPostRejected' = tryPostRejected,
      closed' = closed,
      clockTicks' = clockTicks,
      lastAction' = "boundaryPostStep",
    }

  action boundaryPollStep = all {
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = if (queueLen > 0) queueLen - 1 else 0,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "boundaryPollStep",
  }

  action boundaryCloseStep = all {
    not(closed),
    mutantMode' = mutantMode,
    raised' = nextRaisedOnNotify,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = false,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = false,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes + wakesOnNotify,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = true,
    clockTicks' = clockTicks,
    lastAction' = "boundaryCloseStep",
  }

  action advanceClockStep = all {
    clockTicks < MaxClockTicks,
    mutantMode' = mutantMode,
    raised' = raised,
    waiting0' = waiting0,
    limited0' = limited0,
    token0' = token0,
    registered0' = registered0,
    fired0' = fired0,
    waiting1' = waiting1,
    limited1' = limited1,
    token1' = token1,
    registered1' = registered1,
    fired1' = fired1,
    nextToken' = nextToken,
    armed' = armed,
    completed' = completed,
    wakes' = wakes,
    ignored' = ignored,
    queueLen' = queueLen,
    droppedEnvelopes' = droppedEnvelopes,
    tryPostRejected' = tryPostRejected,
    closed' = closed,
    clockTicks' = clockTicks + 1,
    lastAction' = "advanceClockStep",
  }

  action step = any {
    notifyStep,
    beginWait0Limited,
    beginWait0Unlimited,
    beginWait1Limited,
    beginWait1Unlimited,
    pollWait0,
    pollWait1,
    dropWait0,
    dropWait1,
    fireTimer0,
    fireTimer1,
    lateTimerCallback,
    boundaryTryPostStep,
    boundaryPostStep,
    boundaryPollStep,
    boundaryCloseStep,
    advanceClockStep,
  }

  val activeTokens: Set[int] =
    (if (waiting0 and token0 >= 0 and not(fired0)) Set(token0) else Set())
      .union(if (waiting1 and token1 >= 0 and not(fired1)) Set(token1) else Set())

  val armedMatchesActiveWaiters = armed == activeTokens
  val distinctWaiterTokens = (token0 >= 0 and token1 >= 0) implies token0 != token1
  val raiseWakesAll = not(raised and (registered0 or registered1))
  val noWakerWithoutWait = (registered0 implies waiting0) and (registered1 implies waiting1)
  val boundedQueue = 0 <= queueLen and queueLen <= BoundaryCap
  val clockMonotonic = 0 <= clockTicks and clockTicks <= MaxClockTicks

  val invariant =
    armedMatchesActiveWaiters
      and distinctWaiterTokens
      and raiseWakesAll
      and noWakerWithoutWait
      and boundedQueue
      and clockMonotonic

  run notifyBeforeWaitIsNotLostTest =
    init.then(notifyStep).then(beginWait0Limited).then(pollWait0)
      .expect(invariant and completed == 1 and armed == Set() and nextToken == 0)

  run concurrentWaitersIsolateTimersTest =
    init
      .then(beginWait0Limited)
      .then(pollWait0)
      .then(beginWait1Limited)
      .then(pollWait1)
      .then(dropWait1)
      .then(fireTimer0)
      .then(pollWait0)
      .expect(invariant and completed == 1 and wakes == 1 and armed == Set())

  run notifyWakesBothConcurrentWaitersTest =
    init
      .then(beginWait0Limited)
      .then(pollWait0)
      .then(beginWait1Unlimited)
      .then(pollWait1)
      .then(notifyStep)
      .then(pollWait0)
      .then(pollWait1)
      .expect(invariant and completed == 1 and wakes == 2 and armed == Set())

  run boundaryTryPostAndOverflowTest =
    init
      .then(boundaryTryPostStep)
      .then(boundaryTryPostStep)
      .then(boundaryTryPostStep)
      .then(boundaryPostStep)
      .then(boundaryPollStep)
      .then(boundaryCloseStep)
      .then(advanceClockStep)
      .expect(
        invariant
          and queueLen == 1
          and tryPostRejected == 1
          and droppedEnvelopes == 1
          and closed
          and clockTicks == 1
      )
}
