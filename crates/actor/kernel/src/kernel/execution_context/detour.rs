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

//! The way of a task off the stack of the one that brings it.

use alloc::boxed::Box;

use super::hand_over::{offer, Offer};
use super::PendingWork;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::InternalTaskExecutor;
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "detour_test.rs"]
mod tests;

/// Where a task goes that must not run on the stack of the one that brings it.
///
/// A store may hold its lock while it wakes a future. A poll on that stack, or the drop
/// of the future, can take the same lock and then waits for ever. Still, an executor may
/// run its tasks there: a calling-thread dispatcher does, so does an execution context
/// that was given to the system for it, and so may a thread pool whose queue is full.
///
/// The dispatchers of an actor system have one detour in common, which they return from
/// [`TaskExecutor::detour`]. An executor that wraps a dispatcher returns the detour of
/// that one. The task goes to the first of these that takes it off the stack:
///
/// 1. The threads of the internal dispatcher, where Pekko also goes on with the tasks of
///    `CoordinatedShutdown` (`CoordinatedShutdown.scala:717`). Where it has none, those of
///    the default dispatcher. They run it at once, also after the system has ended.
/// 2. The internal tasks of the system. The next drive runs them, or the next tick when
///    nobody drives the system by hand.
pub struct Detour {
  threads: Option<Arc<dyn TaskExecutor>>,
  tasks: Weak<InternalTaskExecutor>,
  /// Whether the threads may be missing, so that work can wait for the system alone.
  may_lack_threads: bool,
}

impl Detour {
  /// The detour of a system that has `tasks`, and `threads` for them, unless the
  /// execution context that was `given` to the system stands behind those and has none.
  pub(crate) fn new(threads: Option<Arc<dyn TaskExecutor>>, given: bool, tasks: Weak<InternalTaskExecutor>) -> Self {
    let may_lack_threads = given || threads.is_none();
    Self { threads, tasks, may_lack_threads }
  }

  /// Runs `task` on another stack: at the detour of `executor`, and only for an executor
  /// that has none, here.
  pub(crate) fn run(executor: &Arc<dyn TaskExecutor>, task: impl FnOnce() + Send + 'static) {
    match executor.detour() {
      | Some(detour) => detour.take(Box::new(task)),
      | None => task(),
    }
  }

  /// Takes `task` off this stack. Threads that refuse it get that failure to report, and
  /// the system has the task. Once the system is gone, a task that no thread takes is
  /// dropped here.
  fn take(&self, task: Box<dyn FnOnce() + Send>) {
    let left = match &self.threads {
      | Some(threads) => match offer(threads, task, |task| task()) {
        | Offer::Taken => return,
        | Offer::Here(task) | Offer::Dropped(task) => task,
        | Offer::Refused(task, refusal) => {
          // Pekko has no detour, so no frame stands above this report, and the task still has
          // to go to the system.
          ignore_unwind(|| refusal.report_to(threads));
          task
        },
      },
      | None => task,
    };
    if let Some(tasks) = self.tasks.upgrade() {
      tasks.execute_later(left);
    }
  }

  /// Has the system release `work` with its value, unless threads go on with the work.
  pub(crate) fn keep(&self, work: impl FnOnce() -> Box<dyn PendingWork>) {
    if !self.may_lack_threads {
      return;
    }
    match self.tasks.upgrade() {
      | Some(tasks) => tasks.keep(work()),
      | None => work().release(),
    }
  }

  /// Returns whether a thread goes on with the tasks of `dispatcher` without the system.
  /// Only the two executors know, so each gets an empty task.
  pub(crate) fn outlives_system(&self, dispatcher: &Arc<dyn TaskExecutor>) -> bool {
    let takes = |executor: &Arc<dyn TaskExecutor>| {
      let offered = DropOneByOne(Some(offer(executor, (), |()| {})));
      matches!(*offered, Some(Offer::Taken))
    };
    takes(dispatcher) || self.threads.as_ref().is_some_and(takes)
  }
}
