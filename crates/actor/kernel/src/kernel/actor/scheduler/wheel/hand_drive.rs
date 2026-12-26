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

//! The steps of a wheel that no thread moves.
//!
//! Pekko's wheel always has a thread (`LightArrayRevolverScheduler.scala:267`,
//! `nextTick` 331-369). Here the wheel of a system that has no thread for it
//! moves when the system is driven.

use core::time::Duration;

use portable_atomic::Ordering;

use super::TickContext;
use crate::kernel::actor::scheduler::light_array_revolver_scheduler::SchedulerInner;
use crate::kernel::actor::scheduler::LightArrayRevolverScheduler;
use fraktor_actor_port::scheduler::TickOutcome;

impl SchedulerInner {
  /// Returns whether the wheel of a system moves only when the system is
  /// driven: on a platform without threads, and once an installed clock has
  /// ended the thread that goes by the platform's clock.
  ///
  /// The answer is yes as well while a system starts, before its scheduler has
  /// a thread, and for a wheel that a thread outside the system steps.
  pub(in super::super) fn moved_by_hand(&self) -> bool {
    self.in_system.load(Ordering::Acquire) && !self.drives_itself()
  }

  /// Files the queue into a wheel that is moved by hand, as Pekko's thread
  /// does before each sleep (`checkQueue`,
  /// `LightArrayRevolverScheduler.scala:285-305`).
  ///
  /// The next drive may be hours away on the system's clock. So each
  /// scheduling call files the queue itself, and a delay starts at the call, as
  /// in the scheduler of Pekko's test kit, which is driven by hand as well
  /// (`ExplicitlyTriggeredScheduler.scala:114`).
  pub(in super::super) fn file_queue(&self) {
    let scheduled = self.scheduled_count();
    let now_nanos = self.clock_nanos();
    self.wheel.with(|wheel| self.queue.with(|queue| queue.file_up_to(scheduled, wheel, now_nanos)));
  }
}

impl LightArrayRevolverScheduler {
  /// Runs every task whose time has come by the scheduler's clock, as the
  /// driver of a system does on each step (#938): advances the wheel until it
  /// has caught up with the clock, then ingests what was scheduled since.
  ///
  /// It leaves a wheel that has a thread to that thread, which alone steps it,
  /// as in Pekko (`LightArrayRevolverScheduler.scala:267`, #3044).
  ///
  /// While nothing is scheduled it does nothing and reads no clock, so a
  /// system whose boundary reports no time is driven as before. The wheel
  /// passes over the ticks in which no task is due in one step
  /// (`WheelState::skip_idle_ticks`), and looks for them again after each turn
  /// of ticks it steps through. So a drive after a quiet hour does not step
  /// through each tick of the hour. `before_tick` runs before each tick it
  /// steps through.
  pub(crate) fn fire_due_tasks(&self, before_tick: &dyn Fn()) {
    while self.skip_idle_ticks() && self.step_ticks(self.inner.ticks_per_wheel, before_tick) {}
  }

  /// Runs the due tasks of one drive turn of the system, stepping at most
  /// the `SchedulerSettings::catch_up_tick_budget` ticks (#1710). A tick that the
  /// wheel has passed counts as well when overdue tasks wait for it.
  ///
  /// Without a budget the turn is all of
  /// [`fire_due_tasks`](Self::fire_due_tasks), through any tick the clock
  /// passed meanwhile and the step that sleeps, as Pekko's loop does. With
  /// one, `CatchUpTickBudget::turn` plans the ticks the turn steps, and a
  /// turn that leaves nothing behind only takes in the tasks scheduled since,
  /// so it never steps past the budget even when the clock moves during it.
  /// [`is_catching_up`](Self::is_catching_up) then tells the driver whether to
  /// run another turn.
  pub(crate) fn fire_due_tasks_in_turn(&self, before_tick: &dyn Fn()) {
    let Some(budget) = self.inner.catch_up_tick_budget else {
      return self.fire_due_tasks(before_tick);
    };
    if self.skip_idle_ticks() {
      let turn = budget.turn(self.steps_behind());
      if self.step_ticks(turn.ticks(), before_tick) && !turn.more_remains() {
        self.inner.take_in_queue();
      }
    }
  }

  /// Passes over the idle ticks and returns `true`, unless nothing is
  /// scheduled or a thread moves the wheel.
  fn skip_idle_ticks(&self) -> bool {
    let steps = !self.drives_itself() && self.inner.has_scheduled();
    if steps {
      // An executor may go with its cancelled task, so this drops them outside
      // the lock of the wheel.
      drop(self.inner.on_wheel_now(|_, wheel, now_nanos| wheel.skip_idle_ticks(now_nanos)));
    }
    steps
  }

  /// Steps `ticks` ticks and returns `true`, unless it comes up to the clock
  /// or nothing is scheduled any more.
  fn step_ticks(&self, ticks: u64, before_tick: &dyn Fn()) -> bool {
    (0..ticks).all(|_| {
      self.inner.has_scheduled() && {
        before_tick();
        self.next_tick() == TickOutcome::Advanced
      }
    })
  }

  /// Returns the last moment before the wheel's next tick
  /// (`WheelState::moment_before_due_tick`).
  pub(crate) fn moment_before_due_tick(&self, now: Duration) -> Option<Duration> {
    self.inner.wheel.with(|wheel| wheel.moment_before_due_tick(now))
  }

  /// Returns whether a task has come due that waits for the caller to drive the
  /// system. While another thread runs the tasks of a step, that thread goes on with
  /// the next ones, so the caller need not ([`WheelState::turns_away`]).
  ///
  /// [`WheelState::turns_away`]: crate::kernel::actor::scheduler::wheel_state::WheelState::turns_away
  pub(crate) fn needs_drive(&self) -> bool {
    self.has_due_work() && !self.is_stepped_elsewhere()
  }

  /// Returns whether another thread runs the tasks of a step. It then looks at the
  /// wheel again for the caller.
  fn is_stepped_elsewhere(&self) -> bool {
    let caller = TickContext::of_caller();
    self.inner.wheel.with(|wheel| wheel.turns_away(caller))
  }

  /// Returns whether a task has come due that waits for the next drive of the
  /// system. The thread of a wheel that has one runs its tasks without a drive.
  pub(crate) fn has_due_work(&self) -> bool {
    self.inner.moved_by_hand()
      && !self.is_closed()
      && self.inner.has_scheduled()
      && self.inner.on_wheel_now(|inner, wheel, now_nanos| {
        let repeats_at_once = wheel.ticks_behind(now_nanos) > 0 && !inner.queue.with(|queue| queue.is_empty());
        repeats_at_once || wheel.has_due_task(now_nanos)
      })
  }

  /// Returns whether a budgeted turn left due work behind: the scheduler has
  /// a catch-up budget, no thread moves its wheel, it is open, holds an uncancelled task, and its wheel is
  /// behind its clock or holds overdue tasks, and is not stepped by another thread. Without a budget it is always `false`, so the driver of
  /// a system without one behaves as before (#1710).
  pub(crate) fn is_catching_up(&self) -> bool {
    self.inner.catch_up_tick_budget.is_some()
      && !self.drives_itself()
      && !self.is_closed()
      && self.inner.has_active_scheduled()
      && self.steps_behind() > 0
      && !self.is_stepped_elsewhere()
  }

  fn steps_behind(&self) -> u64 {
    self.inner.on_wheel_now(|_, wheel, now_nanos| wheel.steps_behind(now_nanos))
  }

  /// Returns how long the driver of the system may wait before it steps the
  /// wheel again, or `None` when the wheel needs no step of it. An overdue task does
  /// not wait for the next tick. While another thread steps the wheel, the driver
  /// looks again after a tick.
  pub(crate) fn time_until_next_tick(&self) -> Option<Duration> {
    if self.drives_itself() || self.is_closed() || !self.inner.has_scheduled() {
      return None;
    }
    if self.is_stepped_elsewhere() {
      return Some(self.tick_duration());
    }
    let sleep_nanos = self.inner.on_wheel_now(|_, wheel, now_nanos| {
      if wheel.has_pending_due() {
        return 0;
      }
      wheel.sleep_time_nanos(now_nanos)
    });
    Some(Duration::from_nanos(sleep_nanos.max(0).unsigned_abs()))
  }
}
