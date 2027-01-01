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

//! The submission of a task to an executor, and what becomes of one that fails.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::any;

use fraktor_actor_port::{thread::NoThread, ExecutionFailure, PanicPayload, RejectedExecution};

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload, ignore_unwind};

#[cfg(test)]
#[path = "submission_test.rs"]
mod tests;

/// Why the [`execute`](TaskExecutor::execute) of an executor failed.
pub(crate) enum SubmitFailure {
  /// It returned this failure.
  Refused(ExecutionFailure),
  /// It unwound with this panic.
  Unwound(PanicPayload),
}

impl SubmitFailure {
  /// Returns the text, the type name and the value of the cause, as
  /// [`TaskExecutor::report_failure_with_cause`] takes them. A refused task is dropped.
  pub(crate) fn into_parts(self) -> (Option<String>, &'static str, PanicPayload) {
    match self {
      | Self::Refused(ExecutionFailure::Rejected(refused)) => {
        let (task, refusal) = refused.split_task();
        ignore_unwind(|| drop(task));
        (Some(refusal.to_string()), any::type_name::<RejectedExecution>(), Box::new(refusal))
      },
      | Self::Refused(ExecutionFailure::NoThread(refused)) => {
        (Some(refused.to_string()), any::type_name::<NoThread>(), Box::new(refused))
      },
      | Self::Unwound(payload) => {
        let (cause_type, message) = describe_panic_payload(payload.as_ref());
        (message, cause_type, payload)
      },
    }
  }

  /// Has `executor` report this failure.
  ///
  /// # Panics
  ///
  /// Panics when the log handler does. `reportFailure` catches nothing of it
  /// (`AbstractDispatcher.scala:91-102,220-224`), so it goes to the frame that stands above the
  /// report in Pekko. A caller that has no such frame ends it, and says why.
  pub(crate) fn report_to(self, executor: &dyn TaskExecutor) {
    let (message, cause_type, cause) = self.into_parts();
    executor.report_failure_with_cause(message.as_deref(), cause_type, Some(cause));
  }

  /// Returns this failure as the outcome of the work that was not taken.
  pub(crate) fn into_error(self) -> ActorError {
    let (message, cause_type, cause) = self.into_parts();
    ActorError::from_caught_panic(cause, cause_type, message.as_deref())
  }
}

/// Hands `task` to `executor`.
///
/// # Errors
///
/// Returns why the executor failed. Nothing unwinds into the caller on a host that can
/// catch a panic.
pub(crate) fn submit(executor: &dyn TaskExecutor, task: Box<dyn FnOnce() + Send>) -> Result<(), SubmitFailure> {
  match catch_unwind(|| executor.execute(task)) {
    | Ok(taken) => taken.map_err(SubmitFailure::Refused),
    | Err(payload) => Err(SubmitFailure::Unwound(payload)),
  }
}
