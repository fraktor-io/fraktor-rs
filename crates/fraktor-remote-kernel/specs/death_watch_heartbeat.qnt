// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module death_watch_heartbeat {
  // Each transition samples a tick after the subscription or timer event.
  var watchedA: bool
  var watchedB: bool
  var scheduleA: bool
  var scheduleB: bool
  var sendA: bool
  var sendB: bool
  var triggered: bool

  action sample(a: bool, b: bool, pending: bool, fired: bool): bool = all {
    watchedA' = a,
    watchedB' = b,
    scheduleA' = pending,
    scheduleB' = b,
    sendA' = a,
    sendB' = b,
    triggered' = fired,
  }

  action init = sample(false, false, false, false)
  action watchA = all { not(watchedA), sample(true, watchedB, true, false) }
  action watchB = all { not(watchedB), sample(watchedA, true, scheduleA, false) }
  action unwatchA = all { watchedA, sample(false, watchedB, false, false) }
  action unwatchB = all { watchedB, sample(watchedA, false, scheduleA, false) }
  action timerA = sample(watchedA, watchedB, false, scheduleA)
  action tick = sample(watchedA, watchedB, scheduleA, false)
  action step = any { watchA, watchB, unwatchA, unwatchB, timerA, tick }

  val heartbeatRecipients = sendA == watchedA and sendB == watchedB
  val firstHeartbeatTimers = scheduleB == watchedB and (scheduleA implies watchedA)
    and (triggered implies (watchedA and not(scheduleA)))
  val invariant = heartbeatRecipients and firstHeartbeatTimers

  run twoPeersTest = init.then(watchA).then(tick).then(watchB)
    .then(timerA).expect(triggered and not(scheduleA) and sendA and sendB and scheduleB)
    .then(timerA).expect(not(triggered))
    .then(unwatchA).then(timerA).expect(not(sendA) and sendB and not(triggered))
    .then(watchA).expect(scheduleA).then(unwatchB).then(unwatchA).then(tick)
    .expect(not(sendA) and not(sendB))
}
