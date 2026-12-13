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

//! A task registered in a phase of the coordinated shutdown.

use alloc::boxed::Box;
use alloc::string::String;
use core::error::Error;
use core::future::Future;
use core::pin::Pin;

use crate::kernel::actor::actor_system::coordinated_shutdown::task_registry::TaskRegistry;
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::sync::{LockCell, Weak};
use fraktor_actor_port::sync::RawLock;

/// The work a task returns: it ends with success or with the error the
/// phase recovers from or fails with.
use core::mem;
pub(crate) type TaskFuture = Pin<Box<dyn Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send>>;

/// The function a task runs when its phase starts.
pub(crate) type TaskFactory = Box<dyn FnOnce() -> TaskFuture + Send>;

enum TaskState {
  Pending(TaskFactory),
  Cancelled,
  Running,
}

/// One registration of a task.
///
/// Mirrors `CoordinatedShutdown.tasks.TaskDefinition`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:405-487`):
/// a task starts once, from `Pending`, and a cancellation wins only while the
/// task is pending. Each registration is its own task, so the same function
/// added twice under the same name runs twice. A cancellation that wins drops
/// the function and removes the task from the registry, after the lock of its
/// state is released.
pub(crate) struct ShutdownTask {
  phase: String,
  name: String,
  state: LockCell<TaskState>,
  registry: Weak<TaskRegistry>,
}

impl ShutdownTask {
  pub(crate) fn new(
    phase: String,
    name: String,
    factory: TaskFactory,
    lock: Box<dyn RawLock>,
    registry: Weak<TaskRegistry>,
  ) -> Self {
    Self { phase, name, state: LockCell::new(lock, "ShutdownTask::state", TaskState::Pending(factory)), registry }
  }

  pub(crate) fn phase(&self) -> &str {
    &self.phase
  }

  pub(crate) fn name(&self) -> &str {
    &self.name
  }

  /// Marks the task running and returns its function, unless it was
  /// cancelled or has started already.
  pub(crate) fn start(&self) -> Option<TaskFactory> {
    self.state.with(|state| match mem::replace(state, TaskState::Running) {
      | TaskState::Pending(factory) => Some(factory),
      | TaskState::Cancelled => {
        *state = TaskState::Cancelled;
        None
      },
      | TaskState::Running => None,
    })
  }
}

impl Cancellable for ShutdownTask {
  /// Cancels the task unless it has started.
  ///
  /// Returns `true` when the task is cancelled after the call, as the
  /// original's `cancel` does (`CoordinatedShutdown.scala:465-482`): a task
  /// cancelled before answers `true` again, where the documentation of
  /// [`Cancellable::cancel`] promises `false`. A task that has started
  /// answers `false`.
  fn cancel(&self) -> bool {
    let (cancelled, factory) = self.state.with(|state| match mem::replace(state, TaskState::Cancelled) {
      | TaskState::Pending(factory) => (true, Some(factory)),
      | TaskState::Cancelled => (true, None),
      | TaskState::Running => {
        *state = TaskState::Running;
        (false, None)
      },
    });
    if factory.is_some() {
      if let Some(registry) = self.registry.upgrade() {
        registry.remove(self);
      }
    }
    drop(factory);
    cancelled
  }

  fn is_cancelled(&self) -> bool {
    self.state.with(|state| matches!(state, TaskState::Cancelled))
  }
}
