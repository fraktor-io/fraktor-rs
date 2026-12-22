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

use super::super::{InlineTaskExecutor, SchedulerTask, TaskExecutor, TaskHolder};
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
fn a_task_filed_behind_the_wheel_goes_into_the_next_bucket() {
  let mut wheel = WheelState::new(8, 10, Some(0));
  for _ in 0..5 {
    assert!(wheel.advance_bucket().is_empty());
  }
  assert!(wheel.ingest_queue([holder(2)].into_iter(), 0).is_empty());
  assert_eq!(wheel.advance_bucket().len(), 1, "tick 2 has passed, so tick 5 takes the task");
}
