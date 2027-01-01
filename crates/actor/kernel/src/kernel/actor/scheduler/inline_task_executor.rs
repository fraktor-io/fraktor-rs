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

//! Synchronous inline [`TaskExecutor`] implementation.

use alloc::boxed::Box;
use alloc::format;
use core::any::Any;

use fraktor_actor_port::ExecutionFailure;

use super::TaskExecutor;
use crate::kernel::execution_context::{SubmitFailure, TaskReportPanic};
use crate::kernel::execution_host::{catch_unwind, with_quiet_drop, write_standard_err};

/// A [`TaskExecutor`] that runs submitted closures immediately on the calling
/// thread.
///
/// Plays the part of `ExecutionContext.parasitic` of Scala. The panic of a task goes to
/// the report of this executor, which writes it to the standard error, and not to the
/// caller of [`execute`](TaskExecutor::execute). On a host that cannot catch a panic it
/// goes where the host lets it go.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct InlineTaskExecutor;

impl InlineTaskExecutor {
  /// Creates an inline task executor.
  pub const fn new() -> Self {
    Self
  }
}

impl TaskExecutor for InlineTaskExecutor {
  /// # Panics
  ///
  /// Panics when the report of a failed task does, as nothing in `parasitic` catches what its
  /// reporter throws.
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if let Err(payload) = catch_unwind(task) {
      let (message, cause_type, cause) = SubmitFailure::Unwound(TaskReportPanic::let_go(payload)).into_parts();
      self.report_task_failure(message.as_deref(), cause_type, Some(cause));
    }
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    match message {
      | Some(message) => write_standard_err(&format!("InlineTaskExecutor: task failed: {message}")),
      | None => write_standard_err("InlineTaskExecutor: task failed"),
    }
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    with_quiet_drop(cause, |_| match message {
      | Some(message) => write_standard_err(&format!("InlineTaskExecutor: task failed [{cause_type}]: {message}")),
      | None => write_standard_err(&format!("InlineTaskExecutor: task failed [{cause_type}]")),
    });
  }
}
