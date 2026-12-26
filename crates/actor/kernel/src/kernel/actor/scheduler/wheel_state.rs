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

//! Revolving hashed-wheel state machine for [`LightArrayRevolverScheduler`](super::LightArrayRevolverScheduler).

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use super::{Cancellable, TaskHolder};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::{idle_ticks, WheelSlot, WheelTurn};

#[cfg(test)]
#[path = "wheel_state_test.rs"]
mod tests;

/// Pure `no_std + alloc` revolving wheel state.
///
/// Mirrors the wheel array, `tick`, `totalTick`, `checkQueue`, `executeBucket`,
/// and `clearAll` mechanics of Pekko's `LightArrayRevolverScheduler`.
use core::mem;
use core::time::Duration;
pub(crate) struct WheelState {
  start_nanos: Option<i64>,
  tick_nanos: i64,
  wheel_mask: usize,
  tick: i32,
  total_tick: i64,
  wheel: Vec<VecDeque<Arc<TaskHolder>>>,
  spare_queue: VecDeque<Arc<TaskHolder>>,
  /// The tasks that the next steps run before any bucket, those of one tick in each
  /// step. They are due at a tick that the wheel has passed, so none of them has a
  /// bucket to wait in:
  ///
  /// - the rest of a tick, restored when `run_tasks` unwinds, so that a
  ///   replacement driver thread executes them (or `clear_all` discards them if
  ///   restart fails), matching Pekko `LightArrayRevolverScheduler.scala:344-363`
  ///   (#2880);
  /// - tasks that a call filed too late, in the order of their due ticks, as the
  ///   scheduler of Pekko's test kit runs them
  ///   (`ExplicitlyTriggeredScheduler.scala:84-91`, 93-108, #3067). The wheel does
  ///   not move while one waits, so their negative counts of ticks compare.
  pending_due: VecDeque<Arc<TaskHolder>>,
  /// The number of tasks in the buckets, so that an idle driver learns the
  /// wheel is empty without walking every bucket.
  held: usize,
  turn: WheelTurn,
}

impl WheelState {
  /// Creates a wheel with `wheel_size` buckets (must be a power of two).
  /// When `start_nanos` is `None`, the origin is captured lazily on first use.
  pub(crate) fn new(wheel_size: usize, tick_nanos: i64, start_nanos: Option<i64>) -> Self {
    let mut wheel = Vec::with_capacity(wheel_size);
    for _ in 0..wheel_size {
      wheel.push(VecDeque::new());
    }
    Self {
      start_nanos,
      tick_nanos,
      wheel_mask: wheel_size - 1,
      tick: 0,
      total_tick: 0,
      wheel,
      spare_queue: VecDeque::new(),
      pending_due: VecDeque::new(),
      held: 0,
      turn: WheelTurn::free(),
    }
  }

  /// Returns whether another context than `context` runs the tasks of a step. That
  /// context then looks at the wheel again for the caller ([`end_turn`](Self::end_turn)).
  pub(crate) fn turns_away(&mut self, context: usize) -> bool {
    let turned_away = !self.turn.admits(context);
    if turned_away {
      self.turn = self.turn.after_turning_away();
    }
    turned_away
  }

  /// Gives the turn to `context`, which was not turned away, and returns whether it
  /// has to end it. A step inside a task of `context` leaves that to the step
  /// outside.
  pub(crate) fn begin_turn(&mut self, context: usize) -> bool {
    let begins = self.turn.is_free();
    self.turn = self.turn.taken_by(context);
    begins
  }

  /// Ends the turn once its tasks have run, and returns whether another context was
  /// turned away meanwhile, for which the caller has to look at the wheel again.
  pub(crate) fn end_turn(&mut self) -> bool {
    let goes_on = self.turn.goes_on();
    self.turn = WheelTurn::free();
    goes_on
  }

  /// Ensures `start_nanos` is initialized, capturing `now_nanos` on first use.
  pub(crate) fn ensure_started(&mut self, now_nanos: i64) -> i64 {
    *self.start_nanos.get_or_insert(now_nanos)
  }

  /// Returns where the wheel stands: the ticks it has stepped, or `None` before
  /// its origin is known. It is another value after every move of the wheel.
  pub(crate) fn position(&self) -> Option<i64> {
    self.start_nanos.map(|_| self.total_tick)
  }

  /// Returns how many ticks the wheel has stepped, which is the tick it steps next.
  pub(crate) fn ticks_stepped(&self) -> i64 {
    self.total_tick
  }

  /// Computes `start + (total_tick * tick_nanos) - now` using wrapping 64-bit
  /// arithmetic so clock wrap-around behaves identically to Pekko.
  pub(crate) fn sleep_time_nanos(&mut self, now_nanos: i64) -> i64 {
    let start = self.ensure_started(now_nanos);
    start.wrapping_add(self.total_tick.wrapping_mul(self.tick_nanos)).wrapping_sub(now_nanos)
  }

  /// Moves all tasks from `pending` into the wheel buckets and returns any
  /// tasks whose `ticks == 0` for immediate execution outside the lock.
  ///
  /// A task with a due time of its own goes to the tick of that time. It is
  /// returned at once when the time has come.
  ///
  /// The wheel is not ahead of the tick after `now_nanos` here, so every task
  /// goes to a tick that is still to come, as in Pekko's `checkQueue`
  /// (`LightArrayRevolverScheduler.scala:285-305`).
  pub(crate) fn ingest_queue(
    &mut self,
    pending: impl Iterator<Item = Arc<TaskHolder>>,
    now_nanos: i64,
  ) -> Vec<Arc<TaskHolder>> {
    let elapsed = self.elapsed(now_nanos);
    let mut immediate = Vec::new();
    for holder in pending {
      let (from, ticks) = holder.due().map_or((elapsed, holder.ticks()), |due| (due.nanos(), 0));
      if ticks == 0 && from <= elapsed {
        immediate.push(holder);
      } else {
        self.place(holder, from, ticks);
      }
    }
    immediate
  }

  /// Files `holder`, whose delay starts at `now_nanos`, although the wheel may
  /// be behind that time, and returns whether it did.
  ///
  /// The other tasks wait until the wheel has caught up: a repeat that is due
  /// before the next tick, a task with a due time of its own, which no call
  /// counts from, and a task whose ticks the wheel cannot count from where it is
  /// ([`WheelSlot::reaches`]).
  ///
  /// A drive on another thread may have moved the wheel since the call read
  /// `now_nanos`, from which the delay counts all the same. A task due at a tick
  /// the wheel has passed runs in the next step, whether or not the clock moves
  /// until then. In the scheduler of Pekko's test kit an overdue task runs in the
  /// next drive as well (`ExplicitlyTriggeredScheduler.scala:84-91`, 114).
  pub(crate) fn file(&mut self, holder: &Arc<TaskHolder>, now_nanos: i64) -> bool {
    self.skip_empty_ticks(now_nanos);
    let (elapsed, ticks) = (self.elapsed(now_nanos), holder.ticks());
    let files = ticks > 0 && WheelSlot::reaches(self.ticks_behind(now_nanos), ticks);
    if files {
      self.place(Arc::clone(holder), elapsed, ticks);
    }
    files
  }

  /// Puts `holder` where the wheel comes `ticks` ticks after `from`, a time
  /// counted from the start of the wheel.
  fn place(&mut self, holder: Arc<TaskHolder>, from: i64, ticks: i32) {
    let slot = WheelSlot::for_task(from, self.tick_nanos, ticks, self.tick, self.wheel_mask);
    holder.set_ticks(slot.offset());
    if slot.is_passed() {
      let later = self.pending_due.partition_point(|waiting| waiting.ticks() <= slot.offset());
      self.pending_due.insert(later, holder);
    } else {
      self.wheel[slot.bucket()].push_back(holder);
      self.held += 1;
    }
  }

  fn elapsed(&mut self, now_nanos: i64) -> i64 {
    now_nanos.wrapping_sub(self.ensure_started(now_nanos))
  }

  /// Processes the current bucket, deferring tasks with remaining rounds
  /// (`ticks >= wheel_size`), advancing `tick` and `total_tick`, and returning
  /// the due and cancelled tasks to execute or drop outside the lock.
  pub(crate) fn advance_bucket(&mut self) -> Vec<Arc<TaskHolder>> {
    let wheel_size = self.wheel.len() as i32;
    let bucket = WheelSlot::bucket_of(self.tick, self.wheel_mask);
    let mut tasks = mem::take(&mut self.wheel[bucket]);
    let mut put_back = mem::take(&mut self.spare_queue);
    let mut due = Vec::new();

    while let Some(holder) = tasks.pop_front() {
      let remaining = holder.ticks();
      if remaining >= wheel_size && !holder.is_cancelled() {
        holder.set_ticks(remaining - wheel_size);
        put_back.push_back(holder);
      } else {
        due.push(holder);
      }
    }

    self.wheel[bucket] = put_back;
    self.spare_queue = tasks;
    self.tick = self.tick.wrapping_add(1);
    self.total_tick = self.total_tick.wrapping_add(1);
    self.held -= due.len();
    due
  }

  /// Returns whether tasks wait that the next step runs before any bucket.
  pub(crate) fn has_pending_due(&self) -> bool {
    !self.pending_due.is_empty()
  }

  /// Puts the unexecuted tasks of a step back, before the tasks that are due at the
  /// same tick, and preserves their order (#2880).
  ///
  /// The step had passed their tick when the wheel stood at `taken_at`. The wheel may
  /// have moved since: a report of a failure can drive it, and a call moves it over the
  /// ticks of an empty wheel. So their negative counts of ticks start from where the
  /// wheel stands now, as those of the tasks that were filed meanwhile do (#3067).
  pub(crate) fn restore_pending_due(&mut self, remaining: VecDeque<Arc<TaskHolder>>, taken_at: i64) {
    for holder in remaining.into_iter().rev() {
      let due_tick = taken_at + i64::from(holder.ticks().min(-1));
      let due_nanos = due_tick.wrapping_mul(self.tick_nanos);
      let passed = WheelSlot::for_task(due_nanos, self.tick_nanos, 0, self.tick, self.wheel_mask).offset();
      holder.set_ticks(passed);
      let earlier = self.pending_due.partition_point(|waiting| waiting.ticks() < passed);
      self.pending_due.insert(earlier, holder);
    }
  }

  /// Takes the overdue tasks of the earliest tick, in order, for execution outside
  /// the lock. Those of a later tick wait for the next step, so that a drive can fire
  /// the deadlines in between first ([`moment_before_due_tick`](Self::moment_before_due_tick)).
  pub(crate) fn take_pending_due(&mut self) -> Vec<Arc<TaskHolder>> {
    let Some(earliest) = self.pending_due.front().map(|holder| holder.ticks()) else {
      return Vec::new();
    };
    let later = self.pending_due.partition_point(|holder| holder.ticks() <= earliest);
    self.pending_due.drain(..later).collect()
  }

  /// Moves an empty wheel to the tick that replaying its due buckets one by
  /// one would leave it at, without the replay: with no task in any bucket,
  /// each of those steps only counts a tick. A wheel that holds a task is
  /// left alone, so its tasks still run bucket by bucket.
  pub(crate) fn skip_empty_ticks(&mut self, now_nanos: i64) {
    if !self.has_tasks() {
      let behind = self.ticks_behind(now_nanos);
      self.count_ticks(behind);
    }
  }

  /// Counts the ticks up to `now_nanos` in which no task is due
  /// ([`idle_ticks`]) in one step, and leaves the wheel as stepping through
  /// each of them would. Returns the cancelled tasks that this takes out of
  /// the wheel, to drop outside the lock.
  ///
  /// Pekko's thread looks at the wheel in every tick, so it has no use for
  /// this. The clock of a system that is driven by hand may pass hours
  /// between two drives. The step looks at every task that waits, as one turn
  /// of the wheel does, so it does nothing when the wheel is less than a turn
  /// behind.
  pub(crate) fn skip_idle_ticks(&mut self, now_nanos: i64) -> Vec<Arc<TaskHolder>> {
    let mut cancelled = Vec::new();
    if !self.pending_due.is_empty() {
      return cancelled;
    }
    let behind = self.ticks_behind(now_nanos);
    let turn = self.wheel.len() as u64;
    if self.has_tasks() && behind < turn {
      return cancelled;
    }
    let waiting = self.wheel.iter().flatten().filter(|holder| !holder.is_cancelled());
    let idle = idle_ticks(behind, turn, waiting.map(|holder| holder.ticks() as u64).min());
    if idle >= turn {
      for bucket in &mut self.wheel {
        bucket.retain(|holder| {
          let waits = !holder.is_cancelled();
          if waits {
            holder.set_ticks(holder.ticks() - idle as i32);
          } else {
            cancelled.push(Arc::clone(holder));
          }
          waits
        });
      }
      self.held -= cancelled.len();
    }
    self.count_ticks(idle);
    cancelled
  }

  fn count_ticks(&mut self, ticks: u64) {
    self.total_tick = self.total_tick.wrapping_add(ticks as i64);
    self.tick = self.tick.wrapping_add(ticks as i32);
  }

  /// Returns how many ticks `next_tick` would advance before it sleeps at
  /// `now_nanos`: it advances while `start + total_tick * tick_nanos <= now`.
  pub(crate) fn ticks_behind(&mut self, now_nanos: i64) -> u64 {
    let start = self.ensure_started(now_nanos);
    let elapsed = now_nanos.wrapping_sub(start);
    if elapsed < 0 {
      return 0;
    }
    let caught_up = elapsed / self.tick_nanos + 1;
    let behind = caught_up.wrapping_sub(self.total_tick);
    if behind > 0 {
      behind as u64
    } else {
      0
    }
  }

  /// Returns how many steps come before the one that sleeps at `now_nanos`: one for
  /// each tick at which an overdue task is due, and the [`ticks_behind`](Self::ticks_behind).
  pub(crate) fn steps_behind(&mut self, now_nanos: i64) -> u64 {
    let mut last = None;
    let overdue = self.pending_due.iter().map(|holder| holder.ticks());
    let overdue_ticks = overdue.filter(|&ticks| last.replace(ticks) != Some(ticks)).count() as u64;
    overdue_ticks + self.ticks_behind(now_nanos)
  }

  /// Returns the last moment before the tick that the next step runs, when `now`
  /// has reached that tick and there is one. An overdue task comes first, and its
  /// tick lies behind the wheel.
  pub(crate) fn moment_before_due_tick(&mut self, now: Duration) -> Option<Duration> {
    let passed = self.pending_due.front().map_or(0, |holder| i64::from(holder.ticks().min(0)));
    let sleep_nanos = self.sleep_time_nanos(now.as_nanos() as i64).wrapping_add(passed.wrapping_mul(self.tick_nanos));
    if sleep_nanos > 0 {
      return None;
    }
    now.checked_sub(Duration::from_nanos(sleep_nanos.unsigned_abs() + 1))
  }

  /// Returns whether stepping up to `now_nanos` would run a task.
  pub(crate) fn has_due_task(&mut self, now_nanos: i64) -> bool {
    if self.pending_due.iter().any(|holder| !holder.is_cancelled()) {
      return true;
    }
    let behind = self.ticks_behind(now_nanos);
    let turn = self.wheel.len() as u64;
    (0..behind.min(turn)).any(|ahead| {
      let bucket = WheelSlot::bucket_of(self.tick.wrapping_add(ahead as i32), self.wheel_mask);
      // The wheel passes the bucket once for each whole turn in the count.
      let is_due = |holder: &Arc<TaskHolder>| holder.ticks() as u64 / turn * turn + ahead < behind;
      self.wheel[bucket].iter().any(|holder| !holder.is_cancelled() && is_due(holder))
    })
  }

  /// Returns whether a task waits in a bucket or in `pending_due`, in constant time.
  pub(crate) fn has_tasks(&self) -> bool {
    self.held > 0 || !self.pending_due.is_empty()
  }

  /// Returns whether at least one uncancelled task waits in a bucket or in `pending_due`.
  pub(crate) fn has_active_tasks(&self) -> bool {
    self.pending_due.iter().any(|holder| !holder.is_cancelled())
      || (self.held > 0 && self.wheel.iter().flatten().any(|holder| !holder.is_cancelled()))
  }

  /// Drains any preserved due tasks, every wheel bucket, and `pending`,
  /// returning all remaining task holders in due-then-wheel-then-queue order.
  pub(crate) fn clear_all(&mut self, pending: impl Iterator<Item = Arc<TaskHolder>>) -> Vec<Arc<TaskHolder>> {
    let mut drained: Vec<Arc<TaskHolder>> = self.pending_due.drain(..).collect();
    for bucket in &mut self.wheel {
      drained.extend(bucket.drain(..));
    }
    self.held = 0;
    drained.extend(pending);
    drained
  }
}
