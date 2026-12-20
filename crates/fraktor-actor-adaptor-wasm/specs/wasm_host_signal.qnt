// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The wait and timer protocol of `HostWakeSignal` (crates/fraktor-actor-adaptor-wasm/src/host_wake_signal.rs, #765, #1712).
//
// `ActorSystem::drive_async` waits on the signal with the deadline of the
// next timer. A wait arms at most one host timer, named by a token the host
// keeps the JavaScript handle under. A raise before the wait is not lost, a
// wait that ends for any reason clears its timer, and a callback for a token
// no wait owns changes nothing.
module wasm_host_signal {
  // Tokens a run may allocate; bounds the state space.
  pure val MaxTokens = 3
  // A mutant switch: a raise before the first poll of a wait is kept.
  val keepsEarlyRaise = true
  // A mutant switch: a wait that ends clears its host timer.
  val clearsEndedTimer = true
  // A mutant switch: a dropped wait's stored waker is forgotten.
  val forgetsDroppedWaker = true
  // A mutant switch: a wait arms its host timer only on its first pending poll.
  val armsOnce = true
  // A mutant switch: a raise wakes the stored waker.
  val wakesOnRaise = true

  // The signal's flag, raised by `notify` and lowered by a completed wait.
  var raised: bool
  // Whether a wait exists, whether it may arm a timer, and its token (-1: none).
  var waiting: bool
  var limited: bool
  var token: int
  // Whether the pending wait's waker is stored, so a raise or a fire wakes it.
  var registered: bool
  // The signal's timers: token -> fired.
  var timers: int -> bool
  var nextToken: int
  // The host's armed timers, which the replay reads from its fake host.
  var armed: Set[int]
  // Observations: completed waits, waker wakes, rejected timer callbacks.
  var completed: int
  var wakes: int
  var ignored: int
  var lastAction: str
  // The token of the last timer callback, for the replay (-1: none yet).
  var callbackToken: int
  // A ghost: a raise that no completed wait has consumed yet.
  var notified: bool

  action init = all {
    raised' = false,
    waiting' = false,
    limited' = false,
    token' = -1,
    registered' = false,
    timers' = Map(),
    nextToken' = 0,
    armed' = Set(),
    completed' = 0,
    wakes' = 0,
    ignored' = 0,
    lastAction' = "init",
    callbackToken' = -1,
    notified' = false,
  }

  // The parts of an ended wait: its timer is dropped and, if unfired, cleared.
  def endedTimers(t: int): int -> bool =
    if (t >= 0) timers.keys().exclude(Set(t)).mapBy(k => timers.get(k)) else timers
  def endedArmed(t: int): Set[int] =
    if (t >= 0 and clearsEndedTimer) armed.exclude(Set(t)) else armed

  action notify = all {
    raised' = if (not(registered) and not(keepsEarlyRaise)) raised else true,
    registered' = if (wakesOnRaise) false else registered,
    wakes' = if (registered and wakesOnRaise) wakes + 1 else wakes,
    waiting' = waiting, limited' = limited, token' = token, timers' = timers, nextToken' = nextToken,
    armed' = armed, completed' = completed, ignored' = ignored,
    lastAction' = "notify",
    callbackToken' = callbackToken,
    notified' = true,
  }

  action beginWait(limit: bool): bool = all {
    not(waiting),
    waiting' = true,
    limited' = limit,
    token' = -1,
    raised' = raised, registered' = registered, timers' = timers, nextToken' = nextToken, armed' = armed,
    completed' = completed, wakes' = wakes, ignored' = ignored,
    lastAction' = if (limit) "beginWait(limited)" else "beginWait(unlimited)",
    callbackToken' = callbackToken,
    notified' = notified,
  }

  // One poll of the pending wait.
  action poll = all {
    waiting,
    val done = raised or (token >= 0 and timers.get(token))
    val arms = not(done) and (token < 0 or not(armsOnce)) and limited and nextToken < MaxTokens
    all {
      not(done) implies (token >= 0 or not(limited) or arms),
      raised' = if (raised) false else raised,
      waiting' = not(done),
      limited' = if (done) false else limited,
      token' = if (done) -1 else if (arms) nextToken else token,
      registered' = not(done),
      timers' = if (done) endedTimers(token) else if (arms) timers.put(nextToken, false) else timers,
      nextToken' = if (arms) nextToken + 1 else nextToken,
      armed' = if (done) endedArmed(token) else if (arms) armed.union(Set(nextToken)) else armed,
      completed' = if (done) completed + 1 else completed,
      wakes' = wakes, ignored' = ignored,
      lastAction' = "poll",
      callbackToken' = callbackToken,
      notified' = if (raised) false else notified,
    }
  }

  // The future of a pending wait is dropped before it completes.
  action dropWait = all {
    waiting,
    waiting' = false,
    limited' = false,
    token' = -1,
    registered' = if (forgetsDroppedWaker) false else registered,
    timers' = endedTimers(token),
    armed' = endedArmed(token),
    raised' = raised, nextToken' = nextToken, completed' = completed, wakes' = wakes, ignored' = ignored,
    lastAction' = "dropWait",
    callbackToken' = callbackToken,
    notified' = notified,
  }

  // The host timer of `t` fires and calls `on_timer(t)`.
  action hostFires(t: int): bool = all {
    armed.contains(t),
    armed' = armed.exclude(Set(t)),
    val owned = timers.keys().contains(t) and not(timers.get(t))
    all {
      timers' = if (owned) timers.set(t, true) else timers,
      registered' = if (owned) false else registered,
      wakes' = if (owned and registered) wakes + 1 else wakes,
      ignored' = if (owned) ignored else ignored + 1,
    },
    raised' = raised, waiting' = waiting, limited' = limited, token' = token, nextToken' = nextToken,
    completed' = completed,
    lastAction' = "hostFires",
    callbackToken' = t,
    notified' = notified,
  }

  // The host calls `on_timer(t)` for a token no pending wait owns, as a
  // callback that raced the clear of an ended wait.
  action lateCallback(t: int): bool = all {
    t < nextToken,
    not(timers.keys().contains(t)),
    ignored' = ignored + 1,
    raised' = raised, waiting' = waiting, limited' = limited, token' = token, registered' = registered,
    timers' = timers, nextToken' = nextToken, armed' = armed, completed' = completed, wakes' = wakes,
    lastAction' = "lateCallback",
    callbackToken' = t,
    notified' = notified,
  }

  action step = any {
    notify,
    nondet limit = Set(true, false).oneOf()
    beginWait(limit),
    poll,
    dropWait,
    nondet t = 0.to(MaxTokens - 1).oneOf()
    any { hostFires(t), lateCallback(t) },
  }

  // A wait arms at most one host timer, and only its own.
  val atMostOneArmed = armed.size() <= 1 and armed.forall(t => t == token)
  // No host timer outlives the wait that armed it.
  val noTimerWithoutWait = not(waiting) implies armed == Set()
  // A raise is never pending alongside a stored waker it did not wake.
  val raiseWakes = not(raised and registered)
  // A raise, including one before any wait, stays until a wait consumes it.
  val raiseNotLost = notified == raised
  // Only a pending wait keeps a waker, so a dropped wait is never woken.
  val noWakerWithoutWait = registered implies waiting
  val invariant = atMostOneArmed and noTimerWithoutWait and raiseWakes and raiseNotLost and noWakerWithoutWait

  run notifyBeforeWaitIsNotLostTest =
    init.then(notify).then(beginWait(true)).then(poll)
      .expect(completed == 1 and armed == Set() and nextToken == 0)

  run timerWakesWaitTest =
    init.then(beginWait(true)).then(poll).then(hostFires(0)).then(poll)
      .expect(completed == 1 and wakes == 1 and armed == Set())

  run notifyClearsArmedTimerTest =
    init.then(beginWait(true)).then(poll).then(notify).then(poll).then(lateCallback(0))
      .expect(completed == 1 and wakes == 1 and armed == Set() and ignored == 1)

  run repeatedPollArmsOnceTest =
    init.then(beginWait(true)).then(poll).then(poll)
      .expect(armed == Set(0) and nextToken == 1 and completed == 0)

  run droppedWaitClearsTimerTest =
    init.then(beginWait(true)).then(poll).then(dropWait).then(beginWait(true)).then(poll)
      .expect(armed == Set(1) and completed == 0)

  run droppedWaitIsNotWokenTest =
    init.then(beginWait(true)).then(poll).then(dropWait).then(notify)
      .expect(wakes == 0 and armed == Set() and raised)

  run unlimitedWaitArmsNothingTest =
    init.then(beginWait(false)).then(poll).then(notify).then(poll)
      .expect(completed == 1 and wakes == 1 and nextToken == 0)
}
