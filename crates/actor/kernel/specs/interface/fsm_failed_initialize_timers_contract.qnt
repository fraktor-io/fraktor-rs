// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Pekko v2.0.0 FSM.scala:593-618, 700-702, 885-890, 924-945.
// An undefined initial state records Failure and clears the timers already
// present. Later requests still take effect. postStop does not terminate
// twice, so it leaves those later reservations alone.
// Every request reaches the scheduler at the call, before `initialize` returns
// and before the actor starts (#2761).
module fsm_failed_initialize_timers {
  type Command = Init | StartT | StartU | CancelT | InitMissing | Start | Stop
  var lastAction: Command

  pure val Building = 0
  pure val Running = 1
  pure val Stopped = 2

  var phase: int
  var failed: bool
  // The timers the scheduler has to send.
  var registered: Set[str]
  // The uncancelled requests made since the first failed initialize.
  var later: Set[str]

  action init = all {
    lastAction' = Init,
    phase' = Building,
    failed' = false,
    registered' = Set(),
    later' = Set(),
  }

  action request(registeredAfter: Set[str], laterAfter: Set[str], command: Command): bool = all {
    phase == Building,
    lastAction' = command,
    phase' = phase,
    failed' = failed,
    registered' = registeredAfter,
    later' = if (failed) laterAfter else later,
  }

  action startT = request(registered.union(Set("T")), later.union(Set("T")), StartT)
  action startU = request(registered.union(Set("U")), later.union(Set("U")), StartU)
  action cancelT = request(registered.exclude(Set("T")), later.exclude(Set("T")), CancelT)

  action initializeWith(keepEarlier: bool): bool = all {
    phase == Building,
    phase' = phase,
    lastAction' = InitMissing,
    failed' = true,
    registered' = if (failed or keepEarlier) registered else Set(),
    later' = later,
  }

  action initMissing = initializeWith(false)

  action start = all {
    phase == Building,
    lastAction' = Start,
    phase' = Running,
    failed' = failed,
    registered' = registered,
    later' = later,
  }

  action stopWith(clearLater: bool): bool = all {
    phase == Running,
    lastAction' = Stop,
    phase' = Stopped,
    failed' = failed,
    registered' = if (failed and not(clearLater)) registered else Set(),
    later' = later,
  }

  action stop = stopWith(false)
  // Starting an already present name and cancelling an absent one leave
  // the projected name sets unchanged. A second failed initialize is also
  // a stutter: the recorded reason makes it skip cleanup.
  action step = any {
    all { not(registered.contains("T")), startT },
    all { not(registered.contains("U")), startU },
    all { registered.contains("T"), cancelT },
    all { not(failed), initMissing },
    start,
    stop,
  }

  action stepKeepsEarlier = any { startT, initializeWith(true) }
  action stepClearsLater = any { initMissing, startU, start, stopWith(true) }

  val failedInitializeKeepsOnlyLaterTimers = failed implies registered == later

  val invariant = failedInitializeKeepsOnlyLaterTimers

  run timersAfterAFailedInitializeStandTest =
    init.then(startT).expect(registered == Set("T"))
      .then(initMissing).expect(registered == Set())
      .then(startU).then(start)
      .expect(registered == Set("U") and invariant)

  run stopAfterAFailedInitializeKeepsLaterTimersTest =
    init.then(startT).then(initMissing).then(startT).then(startU).then(cancelT)
      .then(start).then(stop)
      .expect(registered == Set("U") and invariant)

  run bugKeepsTimersTest =
    init.then(startT).then(initializeWith(true))
      .expect(registered == Set("T") and not(failedInitializeKeepsOnlyLaterTimers))
      .then(start).expect(registered == Set("T") and not(invariant))

  run bugStopEndsLaterTimersTest =
    init.then(initMissing).then(startU).then(start).then(stopWith(true))
      .expect(registered == Set() and not(failedInitializeKeepsOnlyLaterTimers))
}
