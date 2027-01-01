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

//! Where the panic of a step of a future goes, and that of a task past its executor.

use super::{SubmitFailure, TaskReportPanic};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};

/// Runs `body`, and has `executor` report its panic.
///
/// # Panics
///
/// Panics when the log handler does ([`SubmitFailure::report_to`]).
pub(crate) fn report_panic_of(body: impl FnOnce(), executor: &dyn TaskExecutor) {
  if let Err(payload) = catch_unwind(body) {
    SubmitFailure::Unwound(payload).report_to(executor);
  }
}

/// Runs `task`, a task of `executor` that goes past it, and ends its panic as the executor would:
/// `TaskInvocation.run` logs it as the failure of a task (`AbstractDispatcher.scala:58-64`).
///
/// Pekko has no such way past a dispatcher. There a panic of that log ends the thread of the
/// dispatcher, and here it ends at once, because the thread belongs to somebody else.
pub(crate) fn run_past(executor: &dyn TaskExecutor, task: impl FnOnce()) {
  if let Err(payload) = catch_unwind(task) {
    ignore_unwind(|| {
      let failure = SubmitFailure::Unwound(TaskReportPanic::let_go(payload));
      let (message, cause_type, cause) = failure.into_parts();
      executor.report_task_failure(message.as_deref(), cause_type, Some(cause));
    });
  }
}
