// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for LARS background timer thread replacement on tick failure
// (`crates/actor/kernel/specs/impl/scheduler_driver_restart_impl.qnt`, #2723,
// Apache Pekko v2.0.0 `actor/LightArrayRevolverScheduler.scala:307-329`).
module scheduler_driver_restart_rules {
  type Contract = {
    threadNumber: int,
    closed: bool,
    pendingTasks: int,
    driverFailedLogs: int,
    uncaughtOnOldThread: int,
  }

  pure val fresh: Contract = {
    threadNumber: 1,
    closed: false,
    pendingTasks: 1,
    driverFailedLogs: 0,
    uncaughtOnOldThread: 0,
  }

  pure def observe(
    c: Contract,
    threadNumber: int,
    closed: bool,
    pendingTasks: int,
    driverFailedLogs: int,
    uncaughtOnOldThread: int,
  ): Contract = {
    threadNumber: threadNumber,
    closed: closed,
    pendingTasks: pendingTasks,
    driverFailedLogs: driverFailedLogs,
    uncaughtOnOldThread: uncaughtOnOldThread,
  }

  pure def contractHolds(c: Contract): bool = all {
    c.uncaughtOnOldThread == c.driverFailedLogs,
    not(c.closed) implies (c.threadNumber == 1 + c.driverFailedLogs),
    c.closed implies c.pendingTasks == 0,
  }
}
