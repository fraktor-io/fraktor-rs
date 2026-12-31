// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The execution context of a stubbed actor system.

use std::{
  collections::VecDeque,
  mem,
  sync::{Mutex, MutexGuard, PoisonError},
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_port::ExecutionFailure;

type Task = Box<dyn FnOnce() + Send>;

/// Keeps the tasks that it gets until the test kit runs them.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.internal.ControlledExecutor`.
#[derive(Default)]
pub(crate) struct ControlledExecutor {
  tasks: Mutex<DropOneByOne<VecDeque<Task>>>,
}

impl ControlledExecutor {
  /// Runs the tasks in the order they came, and then those that they hand over.
  ///
  /// Mirrors `ControlledExecutor.runAll`.
  ///
  /// # Panics
  ///
  /// Panics with the panic of a task, and keeps the tasks behind it.
  pub(crate) fn run_all(&self) {
    while let Some(task) = self.next() {
      task();
    }
  }

  /// Drops the tasks that have not run, and those that their drop hands over.
  /// One of them may hold this executor, and would then stay alive with it.
  pub(crate) fn discard_all(&self) {
    loop {
      let tasks = mem::take(&mut *self.lock());
      if tasks.is_empty() {
        return;
      }
      drop(tasks);
    }
  }

  /// Takes the oldest task out, so that it runs without the lock.
  fn next(&self) -> Option<Task> {
    self.lock().pop_front()
  }

  fn lock(&self) -> MutexGuard<'_, DropOneByOne<VecDeque<Task>>> {
    self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

impl TaskExecutor for ControlledExecutor {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.lock().push_back(task);
    Ok(())
  }

  /// Prints the failure, as `ControlledExecutor.reportFailure` does.
  fn report_failure(&self, message: Option<&str>) {
    eprintln!("{}", message.unwrap_or("a failure without a message"));
  }
}
