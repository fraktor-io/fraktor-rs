// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of LARS background timer thread replacement on tick failure
// (`crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs`,
// #2723, Apache Pekko v2.0.0 `actor/LightArrayRevolverScheduler.scala:307-329`):
//   - On a failure that leaves a tick, the timer thread logs
//     `"exception on LARS’ timer thread"`, creates a new thread from the
//     thread factory, logs `"starting new LARS thread"`, starts the new thread,
//     and rethrows so the uncaught handler logs the failure with the old
//     thread's name.
//   - When the new thread cannot start, it logs
//     `"LARS cannot start new thread, ship’s going down!"`, drops remaining
//     tasks, and closes the scheduler so later schedules are refused.
//
// Broken mode (negative control):
//   - `ReuseSameThread`: logs `DriverFailed` and `DriverGoesOn` but keeps
//     running on the same thread without rethrowing or starting a new thread.
module scheduler_driver_restart_impl {
  import scheduler_driver_restart_rules as contract from "../boundary/scheduler_driver_restart_boundary"

  type Mode = Fixed | ReuseSameThread

  type State = {
    mode: Mode,
    threadNumber: int,
    closed: bool,
    pendingTasks: int,
    driverFailedLogs: int,
    goesOnLogs: int,
    restartFailedLogs: int,
    uncaughtOnOldThread: int,
    lateScheduleRejected: bool,
  }

  var s: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    s' = {
      mode: mode,
      threadNumber: 1,
      closed: false,
      pendingTasks: 1,
      driverFailedLogs: 0,
      goesOnLogs: 0,
      restartFailedLogs: 0,
      uncaughtOnOldThread: 0,
      lateScheduleRejected: false,
    },
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  action initReuseSameThread = initWith(ReuseSameThread)

  action failTickRestartOk: bool = all {
    not(s.closed),
    s.driverFailedLogs < 2,
    if (s.mode == ReuseSameThread) {
      all {
        s' = {
          ...s,
          driverFailedLogs: s.driverFailedLogs + 1,
          goesOnLogs: s.goesOnLogs + 1,
        },
        seen' = contract::observe(seen, s.threadNumber, s.closed, s.pendingTasks, s.driverFailedLogs + 1, s.uncaughtOnOldThread),
      }
    } else {
      all {
        s' = {
          ...s,
          threadNumber: s.threadNumber + 1,
          driverFailedLogs: s.driverFailedLogs + 1,
          goesOnLogs: s.goesOnLogs + 1,
          uncaughtOnOldThread: s.uncaughtOnOldThread + 1,
        },
        seen' = contract::observe(seen, s.threadNumber + 1, s.closed, s.pendingTasks, s.driverFailedLogs + 1, s.uncaughtOnOldThread + 1),
      }
    },
  }

  action failTickRestartRefused: bool = all {
    not(s.closed),
    s.driverFailedLogs < 2,
    if (s.mode == ReuseSameThread) {
      all {
        s' = {
          ...s,
          driverFailedLogs: s.driverFailedLogs + 1,
          goesOnLogs: s.goesOnLogs + 1,
        },
        seen' = contract::observe(seen, s.threadNumber, s.closed, s.pendingTasks, s.driverFailedLogs + 1, s.uncaughtOnOldThread),
      }
    } else {
      all {
        s' = {
          ...s,
          closed: true,
          pendingTasks: 0,
          driverFailedLogs: s.driverFailedLogs + 1,
          goesOnLogs: s.goesOnLogs + 1,
          restartFailedLogs: s.restartFailedLogs + 1,
          uncaughtOnOldThread: s.uncaughtOnOldThread + 1,
        },
        seen' = contract::observe(seen, s.threadNumber, true, 0, s.driverFailedLogs + 1, s.uncaughtOnOldThread + 1),
      }
    },
  }

  action scheduleAfterClose: bool = all {
    s.closed,
    s' = { ...s, lateScheduleRejected: true },
    seen' = seen,
  }

  action idle: bool = all {
    s' = s,
    seen' = seen,
  }

  action step = any {
    failTickRestartOk,
    failTickRestartRefused,
    scheduleAfterClose,
    idle,
  }

  invariant contractKept = contract::contractHolds(seen)
  val uncaughtMatchesFailures = s.uncaughtOnOldThread == s.driverFailedLogs
  val threadAdvancesOnSuccess =
    not(s.closed) implies (s.threadNumber == 1 + s.driverFailedLogs)
  val closedDropsRemaining = s.closed implies s.pendingTasks == 0
  val invariant = all {
    contractKept,
    uncaughtMatchesFailures,
    threadAdvancesOnSuccess,
    closedDropsRemaining,
  }

  run restartOkTest =
    initWith(Fixed)
      .then(failTickRestartOk)
      .expect(s.threadNumber == 2 and s.uncaughtOnOldThread == 1 and not(s.closed) and invariant)

  run restartRefusedTest =
    initWith(Fixed)
      .then(failTickRestartRefused)
      .expect(s.closed and s.pendingTasks == 0 and s.restartFailedLogs == 1 and invariant)
      .then(scheduleAfterClose)
      .expect(s.lateScheduleRejected and invariant)

  run reuseSameThreadViolatesInvariantTest =
    initWith(ReuseSameThread)
      .then(failTickRestartOk)
      .expect(s.threadNumber == 1 and s.uncaughtOnOldThread == 0 and not(invariant))
}
