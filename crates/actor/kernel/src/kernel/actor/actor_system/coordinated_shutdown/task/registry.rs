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

//! The tasks of the coordinated shutdown, by phase.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor::actor_system::coordinated_shutdown::task::shutdown_task::{ShutdownTask, TaskFactory};
use crate::kernel::sync::{Arc, LockCell};
use fraktor_actor_port::sync::LockFactory;

/// The tasks registered in each phase.
///
/// Mirrors `CoordinatedShutdown.tasks.registeredPhases`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:405`
/// and `:510-534`). A phase keeps its entry once a task was registered in it,
/// even when every task has been cancelled, as the original's merge leaves an
/// empty set behind. Once the run has ended, the registry keeps no task: a
/// task can no longer run, and a task that holds the shutdown would keep it
/// alive.
use core::mem;
use core::ptr;
pub(crate) struct TaskRegistry {
  locks: &'static dyn LockFactory,
  state: LockCell<Registered>,
}

/// The tasks of each phase, and whether the run has ended.
struct Registered {
  phases: BTreeMap<String, Vec<Arc<ShutdownTask>>>,
  closed: bool,
}

impl TaskRegistry {
  /// Returns an empty registry whose locks, and those of its tasks, `locks`
  /// makes.
  pub(crate) fn new(locks: &'static dyn LockFactory) -> Self {
    let state =
      LockCell::new(locks.new_lock(), "TaskRegistry::state", Registered { phases: BTreeMap::new(), closed: false });
    Self { locks, state }
  }

  /// Adds a new task to `phase`, beside the tasks already there. After the
  /// run has ended, the task is returned without being kept.
  pub(crate) fn register(this: &Arc<Self>, phase: &str, name: &str, factory: TaskFactory) -> Arc<ShutdownTask> {
    let task = Arc::new(ShutdownTask::new(
      String::from(phase),
      String::from(name),
      factory,
      this.locks.new_lock(),
      Arc::downgrade(this),
    ));
    this.state.with(|state| {
      let tasks = state.phases.entry(String::from(phase)).or_default();
      if !state.closed {
        tasks.push(Arc::clone(&task));
      }
    });
    task
  }

  /// Drops the tasks of every phase once the run has ended, after the lock
  /// is released, and keeps no task registered later. The phases keep their
  /// entries.
  pub(crate) fn close(&self) {
    let dropped: Vec<Vec<Arc<ShutdownTask>>> = self.state.with(|state| {
      state.closed = true;
      state.phases.values_mut().map(mem::take).collect()
    });
    drop(dropped);
  }

  /// Removes `task`, which was cancelled, from its phase.
  pub(crate) fn remove(&self, task: &ShutdownTask) {
    let removed = self.state.with(|state| {
      let tasks = state.phases.get_mut(task.phase())?;
      let index = tasks.iter().position(|registered| ptr::eq(Arc::as_ptr(registered), task))?;
      Some(tasks.remove(index))
    });
    drop(removed);
  }

  /// Returns the tasks of `phase` as they are now, or `None` when no task
  /// was ever registered in it.
  pub(crate) fn tasks(&self, phase: &str) -> Option<Vec<Arc<ShutdownTask>>> {
    self.state.with(|state| state.phases.get(phase).cloned())
  }

  /// Returns the names of the phases a task was registered in.
  pub(crate) fn phases(&self) -> Vec<String> {
    self.state.with(|state| state.phases.keys().cloned().collect())
  }
}
