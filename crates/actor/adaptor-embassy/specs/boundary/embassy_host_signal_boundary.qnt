// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Model of `EmbassyWakeSignal`, `EmbassyBoundary`, and `EmbassyClock`
// (crates/actor/adaptor-embassy, #2063).
//
// Captures:
// - Multi-waiter `EmbassyWakeSignal` (two concurrent wait slots with disjoint
//   timer tokens, early-raise preservation, timer cancellation on completion
//   or drop, and stale/late callback rejection).
// - `EmbassyBoundary::close` notifying the wake signal once, at the end of its
//   system.
// - Monotonic `EmbassyClock` advancing in lockstep with `EmbassyHost::now`
//   and `EmbassyBoundary::monotonic_time`.
//
// `embassy_host_signal_rules` says what the signal promises to those who wait on
// it and to the host whose timers it arms. `embassy_host_signal` is the model of
// the adaptor that keeps it.
module embassy_host_signal_rules {
  // A wait on the signal. `registered` says that a raise wakes it. `token` names the
  // timer of a limited wait, and is negative while it has none.
  type Wait = { waiting: bool, registered: bool, token: int, fired: bool }

  // The signal, its two waits, and the timers that the host has armed for it.
  // `notified` says that the last step raised the signal.
  type Contract = { notified: bool, raised: bool, first: Wait, second: Wait, armed: Set[int] }

  // The timer that a wait still needs.
  pure def needed(wait: Wait): Set[int] =
    if (wait.waiting and wait.token >= 0 and not(wait.fired)) Set(wait.token) else Set()

  // The host has a timer for each limited wait that needs one, and no other: none
  // outlives its wait.
  pure def armsOnlyNeededTimers(c: Contract): bool = c.armed == needed(c.first).union(needed(c.second))

  // Two waits never share a timer.
  pure def separatesTheTimers(c: Contract): bool =
    (c.first.token >= 0 and c.second.token >= 0) implies c.first.token != c.second.token

  // A raise is kept until a wait takes it, also when nobody waits yet.
  pure def keepsTheRaise(c: Contract): bool = c.notified implies c.raised

  // A raise wakes everybody who waits. So it stays only while nobody is registered.
  pure def raiseWakesAll(c: Contract): bool = not(c.raised and (c.first.registered or c.second.registered))

  // Nobody is woken who does not wait any more.
  pure def wakesOnlyWaits(c: Contract): bool = and {
    c.first.registered implies c.first.waiting,
    c.second.registered implies c.second.waiting,
  }

  pure def contractHolds(c: Contract): bool = and {
    armsOnlyNeededTimers(c),
    separatesTheTimers(c),
    keepsTheRaise(c),
    raiseWakesAll(c),
    wakesOnlyWaits(c),
  }
}

module embassy_host_signal {
  import embassy_host_signal_rules.*

  pure val MaxTokens = 4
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
    closed' = false,
    clockTicks' = 0,
    lastAction' = "init",
  }

  action init = initWith("fixed")
  action initLosesEarlyRaise = initWith("losesEarlyRaise")
  action initKeepsEndedTimer = initWith("keepsEndedTimer")
  action initWakesDroppedWait = initWith("wakesDroppedWait")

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
    closed' = closed,
    clockTicks' = clockTicks,
    lastAction' = "lateTimerCallback",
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
    boundaryCloseStep,
    advanceClockStep,
  }

  // The state of the adaptor, as those who wait and the host see it.
  val seen: Contract = {
    notified: Set("notifyStep", "boundaryCloseStep").contains(lastAction),
    raised: raised,
    first: { waiting: waiting0, registered: registered0, token: token0, fired: fired0 },
    second: { waiting: waiting1, registered: registered1, token: token1, fired: fired1 },
    armed: armed,
  }

  val clockMonotonic = 0 <= clockTicks and clockTicks <= MaxClockTicks

  val invariant = and {
    contractHolds(seen),
    clockMonotonic,
  }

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

  run boundaryCloseWakesWaiterTest =
    init
      .then(beginWait0Unlimited)
      .then(pollWait0)
      .then(boundaryCloseStep)
      .then(advanceClockStep)
      .then(pollWait0)
      .expect(invariant and closed and completed == 1 and wakes == 1 and clockTicks == 1)
}
