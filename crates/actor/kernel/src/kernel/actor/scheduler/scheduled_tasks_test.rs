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

//! Test-side reads of [`ScheduledTasks`](super::ScheduledTasks).

use alloc::boxed::Box;
use alloc::vec::Vec;

use super::super::{FnSchedulerTask, InlineTaskExecutor, SchedulerTask, TaskExecutor, TaskHolder};
use super::ScheduledTasks;
use crate::kernel::sync::Arc;

impl ScheduledTasks {
  /// Returns the number of tasks that wait to be filed.
  pub(crate) fn len(&self) -> usize {
    self.waiting.len()
  }
}

fn holder(ticks: i32) -> Arc<TaskHolder> {
  let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(FnSchedulerTask::new(|| {})) as Box<dyn SchedulerTask>);
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  Arc::new(TaskHolder::new(task, ticks, executor))
}

fn ticks(taken: impl Iterator<Item = Arc<TaskHolder>>) -> Vec<i32> {
  taken.map(|holder| holder.ticks()).collect()
}

#[test]
fn take_up_to_leaves_the_tasks_scheduled_after_the_count() {
  let mut tasks = ScheduledTasks::new();
  tasks.push(holder(1));
  tasks.push(holder(2));
  let count = tasks.count();
  tasks.push(holder(3));

  assert_eq!(ticks(tasks.take_up_to(count)), [1, 2]);
  assert_eq!(tasks.len(), 1);
  assert_eq!(ticks(tasks.take_up_to(count)), [0; 0], "the count was used up");
  assert_eq!(ticks(tasks.take_up_to(tasks.count())), [3]);
  assert!(tasks.is_empty());
}

#[test]
fn take_up_to_a_count_from_before_other_tasks_came_and_went_takes_nothing() {
  let mut tasks = ScheduledTasks::new();
  tasks.push(holder(1));
  let count = tasks.count();
  assert_eq!(ticks(tasks.take_all()), [1]);
  tasks.push(holder(2));
  tasks.push(holder(3));

  assert_eq!(ticks(tasks.take_up_to(count)), [0; 0]);
  assert_eq!(ticks(tasks.take_all()), [2, 3]);
}
