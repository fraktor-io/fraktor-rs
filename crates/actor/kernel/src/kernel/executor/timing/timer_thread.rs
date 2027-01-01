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

//! Where a task of the scheduler runs that needs no thread of a dispatcher.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_port::ExecutionFailure;

use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::execution_context::TaskReportPanic;

/// Runs a task of the scheduler on the scheduler's own thread, and prints its failure.
///
/// Such a task hands the work of an actor or a router on to its dispatcher, and reports one that
/// refuses it. In Pekko the scheduler does both itself, and a throw of the log handler ends the
/// timer thread (`LightArrayRevolverScheduler.scala:307-330,403-414`). The task raises that throw
/// with [`TaskReportPanic`], which goes on from here. So `execute` lets every panic through, unlike
/// that of an [`InlineTaskExecutor`], and the scheduler around it has it reported.
pub(super) struct TimerThread;

impl TaskExecutor for TimerThread {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    InlineTaskExecutor::new().report_failure(message);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let cause = cause.map(TaskReportPanic::let_go);
    InlineTaskExecutor::new().report_failure_with_cause(message, cause_type, cause);
  }
}
