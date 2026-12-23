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

use super::super::WheelDue;
use super::WheelState;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, SchedulerTask, TaskExecutor, TaskHolder};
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
fn a_task_filed_behind_the_wheel_goes_into_the_next_bucket() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  for _ in 0..5 {
    assert!(wheel.advance_bucket().is_empty());
  }
  assert!(wheel.ingest_queue([holder(2)].into_iter(), 0).is_empty());
  assert_eq!(wheel.advance_bucket().len(), 1, "tick 2 has passed, so tick 5 takes the task");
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
