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

//! What the scheduler hands its log.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::time::Duration;

use fraktor_actor_port::supervision::RunOutcome;

/// An event the scheduler logs, from its driver or from `close`, as Pekko's
/// `LightArrayRevolverScheduler` writes it to its `LoggingAdapter` or its
/// `close` throws it.
pub(crate) enum SchedulerLogEvent {
  /// A task failed: the message of the failure, the name of the type of the
  /// value it threw, and the value when it panicked
  /// (`exception while executing timer task`).
  TaskFailed { message: Option<String>, cause_type: &'static str, payload: Option<Box<dyn Any + Send>> },
  /// The driver failed outside a task, as reporting a failed task does when
  /// the log itself fails (`exception on LARS’ timer thread`,
  /// `LightArrayRevolverScheduler.scala:317`).
  DriverFailed { message: Option<String>, cause_type: &'static str, payload: Option<Box<dyn Any + Send>> },
  /// The driver goes on after a failure of its own (`starting new LARS
  /// thread`, `LightArrayRevolverScheduler.scala:321`).
  DriverGoesOn,
  /// `close` stopped waiting for the driver's tick after `timeout`, as
  /// Pekko's `Await.result(stop(), getShutdownTimeout)` throws
  /// (`LightArrayRevolverScheduler.scala:199`).
  CloseTimedOut { timeout: Duration },
}

/// Which failure a failed run reports.
#[derive(Clone, Copy)]
pub(super) enum Failure {
  /// A task failed.
  Task,
  /// The driver failed outside a task.
  Driver,
}

/// The event that reports `outcome` as `failure`, or `None` when it did not
/// fail.
pub(super) fn failure_event(outcome: RunOutcome, failure: Failure) -> Option<SchedulerLogEvent> {
  let RunOutcome::Failed { message, cause_type, payload } = outcome else {
    return None;
  };
  Some(match failure {
    | Failure::Task => SchedulerLogEvent::TaskFailed { message, cause_type, payload },
    | Failure::Driver => SchedulerLogEvent::DriverFailed { message, cause_type, payload },
  })
}
