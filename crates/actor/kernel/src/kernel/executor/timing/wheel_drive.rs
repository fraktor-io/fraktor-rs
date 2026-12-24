// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The drives of the system's wheel by the caller of the system.

use crate::kernel::executor::executor_value::SharedTables;

impl SharedTables {
  /// Runs the due tasks of the system's wheel
  /// ([`LightArrayRevolverScheduler::fire_due_tasks`]).
  ///
  /// A drive that comes late finds several deadlines due. Pekko keeps every
  /// timer on its one scheduler, so they run in the order of their deadlines.
  /// Here the receive timeouts and the scatter-gather timeouts still have a
  /// table of their own, which the executor looks at after the wheel. So a drive
  /// fires those due earlier than a tick of the wheel before it steps through
  /// that tick, and until the drive comes they wait (`fire_due_timers`).
  /// `docs/pekko-differences/36-deadline-table-per-system.yaml` names the cases
  /// in which one of them can still overtake a task. The rule goes away with the
  /// table, once both are tasks of the wheel (#36, #2635).
  ///
  /// [`LightArrayRevolverScheduler::fire_due_tasks`]: crate::kernel::actor::scheduler::LightArrayRevolverScheduler::fire_due_tasks
  pub(crate) fn fire_due_tasks(&self) {
    self.scheduler.fire_due_tasks(&|| self.fire_timers_before_next_tick());
  }

  /// [`fire_due_tasks`](Self::fire_due_tasks) for one turn of the system's
  /// driver, which may have a budget of ticks.
  pub(crate) fn fire_due_tasks_in_turn(&self) {
    self.scheduler.fire_due_tasks_in_turn(&|| self.fire_timers_before_next_tick());
  }

  /// [`fire_due_tasks_in_turn`](Self::fire_due_tasks_in_turn), skipped when a
  /// background thread already drives the scheduler wheel.
  pub(crate) fn fire_due_tasks_in_turn_if_manual(&self) {
    if !self.scheduler.drives_itself() {
      self.fire_due_tasks_in_turn();
    }
  }

  /// Runs the due tasks of the wheel and then `drain`, and starts over when
  /// another task has come due by the end of it.
  pub(crate) fn fire_due_tasks_around(&self, drain: impl Fn()) {
    loop {
      self.fire_due_tasks();
      drain();
      if !self.scheduler.needs_drive() {
        return;
      }
    }
  }

  fn fire_timers_before_next_tick(&self) {
    self.fire_timers_due_by(&|now| self.scheduler.moment_before_due_tick(now));
  }
}
