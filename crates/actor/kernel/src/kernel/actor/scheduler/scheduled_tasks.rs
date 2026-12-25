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

//! The queue of [`LightArrayRevolverScheduler`](super::LightArrayRevolverScheduler).

use alloc::collections::VecDeque;

use super::wheel_state::WheelState;
use super::{Cancellable, TaskHolder};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::tasks_to_file;

#[cfg(test)]
#[path = "scheduled_tasks_test.rs"]
mod tests;

/// The tasks scheduled and not yet filed into the wheel, in the order they
/// were scheduled.
///
/// It counts every task it takes in. A thread notes the count before it reads
/// the clock, and later files only the tasks counted by then: a task scheduled
/// after the clock was read would start its delay in the past (#2276).
pub(crate) struct ScheduledTasks {
  waiting: VecDeque<Arc<TaskHolder>>,
  count: u64,
}

impl ScheduledTasks {
  pub(crate) const fn new() -> Self {
    Self { waiting: VecDeque::new(), count: 0 }
  }

  pub(crate) fn push(&mut self, holder: Arc<TaskHolder>) {
    self.waiting.push_back(holder);
    self.count = self.count.wrapping_add(1);
  }

  /// Returns how many tasks were ever scheduled.
  pub(crate) fn count(&self) -> u64 {
    self.count
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.waiting.is_empty()
  }

  /// Returns whether at least one uncancelled task waits to be filed.
  pub(crate) fn has_active(&self) -> bool {
    self.waiting.iter().any(|holder| !holder.is_cancelled())
  }

  /// Takes out the tasks scheduled up to the time [`count`](Self::count)
  /// answered `count`, and leaves the later ones.
  pub(crate) fn take_up_to(&mut self, count: u64) -> impl Iterator<Item = Arc<TaskHolder>> + '_ {
    self.waiting.drain(..tasks_to_file(self.count, count, self.waiting.len()))
  }

  /// Files the tasks scheduled up to the time [`count`](Self::count) answered
  /// `count` into `wheel`. Those it does not take ([`WheelState::file`]) keep
  /// their place before the later ones.
  pub(crate) fn file_up_to(&mut self, count: u64, wheel: &mut WheelState, now_nanos: i64) {
    let mut later = self.waiting.split_off(tasks_to_file(self.count, count, self.waiting.len()));
    self.waiting.retain(|holder| !wheel.file(holder, now_nanos));
    self.waiting.append(&mut later);
  }

  pub(crate) fn take_all(&mut self) -> impl Iterator<Item = Arc<TaskHolder>> + '_ {
    self.waiting.drain(..)
  }
}
