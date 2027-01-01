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

//! Execution port used by the scheduler to run due tasks and cancellation hooks.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_port::ExecutionFailure;

use crate::kernel::execution_context::Detour;
use crate::kernel::execution_host::with_quiet_drop;
use crate::kernel::sync::Arc;

/// Executes work submitted by a [`Scheduler`](super::Scheduler).
///
/// Mirrors the `ExecutionContext` argument of Pekko's `Scheduler` methods.
pub trait TaskExecutor: Send + Sync {
  /// Runs `task` on this executor, in place or some time later.
  ///
  /// A failure of the task itself is no error of this call: the executor reports it.
  ///
  /// # Errors
  ///
  /// Returns [`ExecutionFailure::Rejected`] with the task when the executor does not take
  /// it, and [`ExecutionFailure::NoThread`] when it keeps the task without a thread to run
  /// it. `ec.execute` of Pekko throws a `RejectedExecutionException` or an
  /// `OutOfMemoryError` there (`Dispatcher.scala:103-118`, `AbstractDispatcher.scala:208-218`).
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure>;

  /// Reports an execution failure message, or `None` when the failure
  /// carries no text (Pekko's `getMessage` is `null`).
  fn report_failure(&self, _message: Option<&str>) {}

  /// Reports an execution failure with the type name and value of its cause,
  /// as Pekko's `ExecutionContext.reportFailure(t)` receives the thrown value.
  ///
  /// The default forwards `message` to [`report_failure`](Self::report_failure).
  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    _cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    with_quiet_drop(_cause, |_| self.report_failure(message));
  }

  /// Reports the failure of a running task that has the failure as a value, such
  /// as a listener that returns an `Err`, as `TaskInvocation.run` logs an exception
  /// (`dispatch/AbstractDispatcher.scala:55-64`).
  ///
  /// The default forwards to
  /// [`report_failure_with_cause`](Self::report_failure_with_cause).
  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    self.report_failure_with_cause(message, cause_type, cause);
  }

  /// Returns where a task goes that must not run on the stack of the caller, for an
  /// executor whose [`execute`](Self::execute) may run it there.
  ///
  /// The dispatchers of an actor system return the detour of their system. An executor
  /// that wraps another one returns the detour of that one. Without a detour, such as the
  /// default says, everybody takes the stack that `execute` gives.
  fn detour(&self) -> Option<&Detour> {
    None
  }
}

impl<T: TaskExecutor + ?Sized> TaskExecutor for Arc<T> {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    (**self).execute(task)
  }

  fn report_failure(&self, message: Option<&str>) {
    (**self).report_failure(message);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    (**self).report_failure_with_cause(message, cause_type, cause);
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    (**self).report_task_failure(message, cause_type, cause);
  }

  fn detour(&self) -> Option<&Detour> {
    (**self).detour()
  }
}
