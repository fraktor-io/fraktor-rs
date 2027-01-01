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

//! What a log handler panics with when a task reports its own failure.

use alloc::boxed::Box;

use fraktor_actor_port::PanicPayload;

use crate::kernel::execution_host::{catch_unwind, resume_panic};

/// A panic of the log handler that got the failure of the task that still runs.
///
/// A failure of a task leaves the task in Pekko, and `TaskInvocation.run` logs it
/// (`AbstractDispatcher.scala:58-64`). A host that cannot catch a panic would abort on it, so
/// such a task reports the failure itself. Then only the throw of the log handler is left,
/// which leaves `run` and is the business of the thread. This type tells the invocation around
/// the task that it has nothing more to log.
///
/// An execution context of the user that catches what leaves its tasks gets this type as well, and
/// cannot look into it. Nothing is lost there: the failure of the task has been reported to that
/// context, and the host has shown the panic of its log handler.
pub(crate) struct TaskReportPanic(PanicPayload);

impl TaskReportPanic {
  /// Runs `report`, with which a task reports its own failure. A panic of it leaves the task.
  pub(crate) fn of(report: impl FnOnce()) {
    if let Err(payload) = catch_unwind(report) {
      resume_panic(Box::new(Self(payload)));
    }
  }

  /// Returns `payload`, which has left a task, for the invocation to log. The panic of a
  /// report goes on instead.
  pub(crate) fn let_go(payload: PanicPayload) -> PanicPayload {
    match payload.downcast::<Self>() {
      | Ok(reported) => resume_panic(reported.0),
      | Err(payload) => payload,
    }
  }
}
