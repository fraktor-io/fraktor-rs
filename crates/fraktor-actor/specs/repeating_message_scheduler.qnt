// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// One recipient and one repeating reservation. The first delivery and each
// subsequent delivery are separated by one period. Each period is polled once.
//
// A period is a round of three actions, as in Pekko v2.0.0 `Scheduler.scala`
// (`scheduleWithFixedDelay` at 151-163, `scheduleAtFixedRate` at 291-307, and
// the repeating body at 81-103): `advancePeriod` sends the message
// (`receiver ! message`), `checkTermination` reads `receiver.isTerminated`, and
// `endRound` stops (the body throws `SchedulerException`, which ends the
// repetition) or reschedules (`if (get ne null) swap(scheduleOnce(...))`).
// Stopping does not depend on the caller's handle.
//
// Before #1175 the body held the handle as a `Weak` and stopped by upgrading
// it and cancelling. A caller that dropped the handle made the upgrade fail,
// and the round rescheduled. `stopBugUpgradesTheHandle` and
// `stopBugUpgradeFails` are that end of the round; they are not in `step`.
module repeating_message_scheduler {
  type Phase = Idle | Fired | Checked
  type Deliveries = { live: int, dead: int }
  type State = {
    rate: bool,
    registered: bool,
    retained: bool,
    pending: bool,
    terminated: bool,
    detected: bool,
    phase: Phase,
    periods: int,
    deliveries: Deliveries,
  }
  var s: State

  action initMode(rate: bool): bool = s' = {
    rate: rate, registered: false, retained: false, pending: false,
    terminated: false, detected: false, phase: Idle, periods: 0,
    deliveries: { live: 0, dead: 0 },
  }

  action init = any { initMode(false), initMode(true) }

  action schedule = all {
    s.phase == Idle,
    not(s.registered),
    not(s.terminated),
    s' = { ...s, registered: true, retained: true, pending: true },
  }

  action dropHandle = all {
    s.retained,
    s' = { ...s, retained: false },
  }

  action cancel = all {
    s.retained,
    s.pending,
    s' = { ...s, pending: false },
  }

  action terminate = all {
    not(s.terminated),
    s' = { ...s, terminated: true },
  }

  action advancePeriod = all {
    s.phase == Idle,
    s.periods < 8,
    s' = { ...s, periods: s.periods + 1, phase: Fired,
      deliveries: {
        live: s.deliveries.live + (if (s.pending and not(s.terminated)) 1 else 0),
        dead: s.deliveries.dead + (if (s.pending and s.terminated) 1 else 0),
      },
    },
  }

  action checkTermination = all {
    s.phase == Fired,
    s' = { ...s, phase: Checked, detected: s.pending and s.terminated },
  }

  // A detected stop ends the repetition; otherwise the round reschedules unless cancelled.
  action endRound = all {
    s.phase == Checked,
    s' = { ...s, phase: Idle, pending: s.pending and not(s.detected) },
  }

  // Before #1175, with the handle held: the upgrade succeeds and cancels.
  action stopBugUpgradesTheHandle = all {
    s.phase == Checked,
    s.detected,
    s.retained,
    s' = { ...s, phase: Idle, pending: false },
  }

  // Before #1175, with the handle dropped: the upgrade fails and the round reschedules.
  action stopBugUpgradeFails = all {
    s.phase == Checked,
    s.detected,
    not(s.retained),
    s' = { ...s, phase: Idle },
  }

  action step = any {
    schedule, dropHandle, cancel, terminate,
    advancePeriod, checkTermination, endRound,
    s' = s,
  }

  // The round that detected the stopped recipient schedules no further round.
  val noRescheduleAfterDetection = s.phase == Idle and s.detected implies not(s.pending)

  val invariant = s.deliveries.dead <= 1 and noRescheduleAfterDetection

  run fixedDelayDroppedHandleTest = initMode(false)
    .then(schedule).then(dropHandle)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(terminate)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .expect(invariant and s.deliveries == { live: 2, dead: 1 })

  run fixedRateDroppedHandleTest = initMode(true)
    .then(schedule).then(dropHandle)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(terminate)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .expect(invariant and s.deliveries == { live: 2, dead: 1 })

  run explicitCancellationTest = initMode(false)
    .then(schedule)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(cancel).then(dropHandle).then(terminate)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .expect(invariant and s.deliveries == { live: 1, dead: 0 })

  run retainedHandleTest = initMode(false)
    .then(schedule)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(terminate)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .expect(invariant and s.retained and not(s.pending) and s.deliveries == { live: 1, dead: 1 })

  run retainedHandleBugStillStopsTest = initMode(false)
    .then(schedule)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(terminate)
    .then(advancePeriod).then(checkTermination).then(stopBugUpgradesTheHandle)
    .expect(invariant and not(s.pending))
    .then(advancePeriod).then(checkTermination).then(endRound)
    .expect(invariant and s.deliveries == { live: 1, dead: 1 })

  run droppedHandleBugReschedulesTest = initMode(false)
    .then(schedule).then(dropHandle)
    .then(advancePeriod).then(checkTermination).then(endRound)
    .then(terminate)
    .then(advancePeriod).then(checkTermination).then(stopBugUpgradeFails)
    .expect(s.pending and not(noRescheduleAfterDetection) and not(invariant))
}
