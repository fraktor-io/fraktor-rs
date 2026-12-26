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

//! Test-side reads of [`WheelState`](super::WheelState).

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::iter;
use core::time::Duration;

use fraktor_testkit_pbt::rng::SplitMix64;

use super::super::wheel::WheelDue;
use super::super::{Cancellable, InlineTaskExecutor, SchedulerTask, TaskExecutor, TaskHolder};
use super::WheelState;
use crate::kernel::sync::Arc;

struct Nothing;

impl SchedulerTask for Nothing {
  fn run(&self) {}
}

fn holder(ticks: i32) -> Arc<TaskHolder> {
  let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(Nothing) as Box<dyn SchedulerTask>);
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  Arc::new(TaskHolder::new(task, ticks, executor))
}

impl WheelState {
  /// Returns the number of wheel buckets, which no behaviour of the
  /// scheduler shows.
  pub(crate) fn wheel_size(&self) -> usize {
    self.wheel.len()
  }
}

#[test]
fn the_wheel_knows_whether_its_buckets_hold_a_task() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  assert!(!wheel.has_tasks());

  assert!(wheel.ingest_queue([holder(3)].into_iter(), 0).is_empty());
  assert!(wheel.has_tasks());
  let mut due = Vec::new();
  for _ in 0..8 {
    due.extend(wheel.advance_bucket());
  }
  assert_eq!(due.len(), 1, "the task came due within one round");
  assert!(!wheel.has_tasks());

  assert!(wheel.ingest_queue([holder(20)].into_iter(), 0).is_empty());
  for _ in 0..8 {
    assert!(wheel.advance_bucket().is_empty(), "a task rounds away stays in its bucket");
  }
  assert!(wheel.has_tasks());
  assert_eq!(wheel.clear_all(iter::empty()).len(), 1);
  assert!(!wheel.has_tasks());
}

#[test]
fn a_task_filed_behind_the_wheel_waits_for_no_bucket() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  for _ in 0..5 {
    assert!(wheel.advance_bucket().is_empty());
  }
  assert!(!wheel.has_due_task(40));
  assert!(wheel.file(&holder(2), 0));
  assert!(wheel.has_due_task(40), "the clock need not move");
  assert_eq!(wheel.take_pending_due().len(), 1, "tick 2 has passed");
  assert!(!wheel.has_tasks());
}

/// The rest of a step that unwound, and overdue tasks that were filed while that step ran.
#[test]
fn overdue_tasks_and_the_rest_of_a_tick_wait_in_the_order_of_their_ticks() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  let rest = [holder(4), holder(4)];
  for task in &rest {
    assert!(wheel.file(task, 0));
  }
  // Filing into the empty wheel passed over tick 0.
  let taken = (1..5).flat_map(|_| wheel.advance_bucket()).collect();
  let taken_at = wheel.ticks_stepped();
  // The wheel moves on before the step unwinds, so tick 4 is not the last one any more.
  for _ in 0..3 {
    assert!(wheel.advance_bucket().is_empty());
  }
  let overdue = [4, 6, 2, 1].map(holder);
  for task in &overdue {
    assert!(wheel.file(task, 0));
  }
  wheel.restore_pending_due(taken, taken_at);
  let [at_4, at_6, at_2, at_1] = &overdue;
  let expected = [at_1, at_2, &rest[0], &rest[1], at_4, at_6];
  assert_eq!(wheel.steps_behind(70), 4, "one step for each of the ticks 1, 2, 4 and 6");
  let steps = [(); 4].map(|()| wheel.take_pending_due());
  assert_eq!(steps.each_ref().map(Vec::len), [1, 1, 3, 1]);
  let pending = steps.concat();
  assert!(pending.iter().zip(expected).all(|(task, other)| Arc::ptr_eq(task, other)));
}

fn holder_due_at(due_nanos: u64) -> Arc<TaskHolder> {
  let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(Nothing) as Box<dyn SchedulerTask>);
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  let due = WheelDue::after(0, Duration::from_nanos(due_nanos), Duration::from_nanos(10)).expect("a near time");
  Arc::new(TaskHolder::due_at(task, due, executor))
}

/// The number of ticks until the wheel gives `task` out, filed at 12 ns in a
/// wheel of 10 ns ticks that has stepped ticks 0 and 1.
fn ticks_until_due(task: Arc<TaskHolder>) -> usize {
  let mut wheel = WheelState::new(8, 10, Some(0));
  for _ in 0..2 {
    assert!(wheel.advance_bucket().is_empty());
  }
  assert!(wheel.ingest_queue([task].into_iter(), 12).is_empty());
  (2..40).find(|_| !wheel.advance_bucket().is_empty()).expect("the task comes due")
}

#[test]
fn a_due_time_reaches_the_next_boundary_and_a_delay_does_not() {
  assert_eq!(ticks_until_due(holder_due_at(20)), 2);
  assert_eq!(ticks_until_due(holder(1)), 3, "a delay counts from the next boundary");
}

#[test]
fn a_due_time_is_rounded_up_to_a_tick_and_kept_over_several_rounds() {
  assert_eq!(ticks_until_due(holder_due_at(21)), 3);
  assert_eq!(ticks_until_due(holder_due_at(250)), 25);
}

#[test]
fn a_due_time_that_has_come_is_given_out_at_once() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  assert_eq!(wheel.ingest_queue([holder_due_at(10), holder_due_at(12), holder_due_at(13)].into_iter(), 12).len(), 2);
  assert!(wheel.has_tasks());
}

/// Two wheels that take the same tasks. One steps through every tick, as
/// Pekko's thread does, and the other counts the idle ticks at once.
struct TwoWheels {
  stepping: WheelState,
  skipping: WheelState,
  tasks: Vec<[Arc<TaskHolder>; 2]>,
  steps_taken: usize,
}

impl TwoWheels {
  const TICK_NANOS: i64 = 10;

  fn new() -> Self {
    let wheel = || WheelState::new(8, Self::TICK_NANOS, Some(0));
    Self { stepping: wheel(), skipping: wheel(), tasks: Vec::new(), steps_taken: 0 }
  }

  fn file(&mut self, ticks: i32, now: i64) {
    let task = [holder(ticks), holder(ticks)];
    let [stepping, skipping] = task.clone();
    assert!(self.stepping.ingest_queue([stepping].into_iter(), now * Self::TICK_NANOS).is_empty());
    assert!(self.skipping.ingest_queue([skipping].into_iter(), now * Self::TICK_NANOS).is_empty());
    self.tasks.push(task);
  }

  /// Cancels one of the tasks, or none.
  fn cancel_any(&self, random: &mut SplitMix64) {
    if random.next_bool() && !self.tasks.is_empty() {
      let [stepping, skipping] = &self.tasks[random.next_u64_below(self.tasks.len() as u64) as usize];
      assert_eq!(stepping.cancel(), skipping.cancel());
    }
  }

  /// Brings both wheels up to `now` and returns the tick and the number of
  /// each task that ran, as each wheel ran them.
  fn catch_up(&mut self, now: i64) -> [Vec<(i64, usize)>; 2] {
    let now_nanos = now * Self::TICK_NANOS;
    let mut stepped = Vec::new();
    while self.stepping.ticks_behind(now_nanos) > 0 {
      let tick = self.stepping.total_tick;
      stepped.extend(self.stepping.advance_bucket().iter().filter_map(|due| Some((tick, self.number(0, due)?))));
    }
    let mut skipped = Vec::new();
    while self.skipping.ticks_behind(now_nanos) > 0 {
      assert!(self.skipping.skip_idle_ticks(now_nanos).iter().all(|taken| taken.is_cancelled()));
      for _ in 0..self.skipping.wheel_size().min(self.skipping.ticks_behind(now_nanos) as usize) {
        let tick = self.skipping.total_tick;
        skipped.extend(self.skipping.advance_bucket().iter().filter_map(|due| Some((tick, self.number(1, due)?))));
        self.steps_taken += 1;
      }
    }
    [stepped, skipped]
  }

  /// The number of the task that a wheel took out, or `None` when the task was
  /// cancelled.
  fn number(&self, wheel: usize, due: &Arc<TaskHolder>) -> Option<usize> {
    let number = self.tasks.iter().position(|task| Arc::ptr_eq(&task[wheel], due)).expect("a task that was filed");
    (!due.is_cancelled()).then_some(number)
  }
}

#[test]
fn a_wheel_that_counts_idle_ticks_at_once_runs_each_task_at_the_tick_where_stepping_runs_it() {
  let (mut ran, mut ticks, mut steps) = (0, 0, 0);
  for seed in 1..=64 {
    let mut random = SplitMix64::new(seed);
    let mut wheels = TwoWheels::new();
    let mut now = 0;
    for _ in 0..100 {
      for _ in 0..random.next_u64_below(4) {
        wheels.file(1 + random.next_u64_below(200) as i32, now);
      }
      wheels.cancel_any(&mut random);
      now += random.next_u64_below(100) as i64;
      let [stepped, skipped] = wheels.catch_up(now);
      assert_eq!(skipped, stepped, "seed {seed}, up to tick {now}");
      assert_eq!(wheels.skipping.total_tick, wheels.stepping.total_tick);
      assert_eq!(wheels.skipping.held, wheels.stepping.held, "seed {seed}, tasks left in the wheel at tick {now}");
      ran += skipped.len();
    }
    ticks += now;
    steps += wheels.steps_taken;
  }
  assert!(ran > 1_000, "only {ran} tasks ran");
  assert!(steps < ticks as usize, "no tick was passed over in {ticks} ticks");
}

#[test]
fn a_wheel_knows_whether_a_drive_would_run_a_task() {
  let mut answers = [0, 0];
  for seed in 1..=64 {
    let mut random = SplitMix64::new(seed);
    let mut wheels = TwoWheels::new();
    let mut now = 0;
    for _ in 0..100 {
      if random.next_bool() {
        wheels.file(1 + random.next_u64_below(40) as i32, now);
      }
      wheels.cancel_any(&mut random);
      now += random.next_u64_below(20) as i64;
      let due = wheels.stepping.has_due_task(now * TwoWheels::TICK_NANOS);
      let [stepped, _] = wheels.catch_up(now);
      assert_eq!(due, !stepped.is_empty(), "seed {seed}, up to tick {now}");
      answers[usize::from(due)] += 1;
    }
  }
  assert!(answers.iter().all(|&count| count > 1_000), "no and yes: {answers:?}");
}

#[test]
fn the_moment_before_a_tick_is_known_once_the_clock_has_reached_the_tick() {
  let nanos = Duration::from_nanos;
  let mut wheel = WheelState::new(8, 10, Some(0));
  assert_eq!(wheel.moment_before_due_tick(nanos(0)), None, "no time comes before the first tick");
  assert!(wheel.advance_bucket().is_empty());
  for (now, moment) in [(9, None), (10, Some(9)), (35, Some(9))] {
    assert_eq!(wheel.moment_before_due_tick(nanos(now)), moment.map(nanos), "at {now} ns");
  }
  assert!((1..5).all(|_| wheel.advance_bucket().is_empty()));
  assert!(wheel.file(&holder(2), 0));
  assert_eq!(wheel.moment_before_due_tick(nanos(41)), Some(nanos(19)), "the overdue task comes first");
}
