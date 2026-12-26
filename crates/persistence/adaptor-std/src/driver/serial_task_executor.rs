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

//! Runs file storage work one task at a time, in order, on a dispatcher of the actor system.

use std::{
  collections::VecDeque,
  mem,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;

#[cfg(test)]
#[path = "serial_task_executor_test.rs"]
mod tests;

type Task = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Line {
  waiting: VecDeque<Task>,
  /// Whether a [`Turn`] is on its way to the dispatcher or runs there.
  has_turn: bool,
}

/// A [`TaskExecutor`] that keeps the order of its tasks and never runs two of them at once, whatever
/// number of threads `dispatcher` has.
///
/// A journal in Pekko writes inside its actor, whose mailbox does the same
/// (`LeveldbStore.scala:86-151`). The file stores change their files outside an actor, so the line
/// takes the place of the mailbox. It holds no thread while a task waits.
pub(crate) struct SerialTaskExecutor {
  dispatcher: Arc<dyn TaskExecutor>,
  line: Arc<Mutex<Line>>,
}

impl SerialTaskExecutor {
  pub(crate) fn new(dispatcher: Arc<dyn TaskExecutor>) -> Self {
    Self { dispatcher, line: Arc::default() }
  }
}

impl TaskExecutor for SerialTaskExecutor {
  fn execute(&self, task: Task) {
    let starts_turn = {
      let mut line = lock(&self.line);
      line.waiting.push_back(task);
      !mem::replace(&mut line.has_turn, true)
    };
    if starts_turn {
      let turn = Turn(Some(Arc::clone(&self.line)));
      self.dispatcher.execute(Box::new(move || turn.run()));
    }
  }
}

/// The right to run the tasks of the line. Only a turn that the dispatcher has not run holds it.
struct Turn(Option<Arc<Mutex<Line>>>);

impl Turn {
  fn run(mut self) {
    if let Some(line) = self.0.take() {
      while let Some(task) = next_task(&line) {
        let _outcome = panic::catch_unwind(AssertUnwindSafe(task));
      }
    }
  }
}

impl Drop for Turn {
  /// Drops the tasks that wait for a turn that the dispatcher dropped, and lets the next task try again.
  fn drop(&mut self) {
    if let Some(line) = self.0.take() {
      let abandoned = mem::take(&mut *lock(&line));
      drop(abandoned);
    }
  }
}

/// Ends the turn in the same step that finds the line empty, so the next task starts a new turn.
fn next_task(line: &Mutex<Line>) -> Option<Task> {
  let mut line = lock(line);
  let task = line.waiting.pop_front();
  line.has_turn = task.is_some();
  task
}

fn lock(line: &Mutex<Line>) -> MutexGuard<'_, Line> {
  line.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
