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

//! The system's default [`TaskExecutor`].

use alloc::boxed::Box;
use alloc::string::ToString;
use core::any::Any;
use core::time::Duration;

use super::dispatcher_execution_context::{
  DispatcherExecutionContext, DISPATCHER_LOG_SOURCE, TASK_INVOCATION_LOG_SOURCE,
};
use super::executor_value::ACTOR_LOG_CLASS;
use crate::kernel::actor::logging::{Error, EventSink};
use crate::kernel::actor::scheduler::{FnSchedulerTask, SchedulerTask, TaskExecutor};
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::DispatchFailureReporting;
use crate::kernel::event::EventStream;
use crate::kernel::execution_context::Detour;
use crate::kernel::execution_host::with_quiet_drop;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::{sync::LockFactory, ExecutionFailure};

#[cfg(test)]
#[path = "dispatcher_task_executor_test.rs"]
mod tests;

/// Runs scheduled work on the threads of the default dispatcher, and reports its failures as Pekko's default
/// dispatcher does: `MessageDispatcher.reportFailure` reports
/// `Error(t, getClass.getName, getClass, t.getMessage)` to the event stream
/// through `DispatchFailureReporting`.
///
/// A default dispatcher that is driven by hand has no threads. Work that the
/// scheduler's own thread takes out then goes to the executor that the boundary
/// makes for the system's execution context, so that the thread stays free.
/// Any other thread, such as one that drives the system, runs it in place.
///
/// The event names [`DISPATCHER_LOG_SOURCE`] for `reportFailure` and
/// [`TASK_INVOCATION_LOG_SOURCE`] for task-invocation failures, and goes to
/// the system's event stream and to an installed sink, the path the system's
/// own error events take.
pub(crate) struct DispatcherTaskExecutor {
  dispatcher: Arc<DispatcherExecutionContext>,
  event_stream: LockCell<Option<EventStream>>,
  event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
}

impl DispatcherTaskExecutor {
  /// Creates an executor that hands work to the threads of `dispatcher` and
  /// publishes to the sink held in `event_sink`.
  pub(crate) fn new(
    dispatcher: Arc<DispatcherExecutionContext>,
    event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  ) -> Self {
    let event_stream = LockCell::new(SpinLockFactory.new_lock(), "DispatcherTaskExecutor::event_stream", None);
    Self { dispatcher, event_stream, event_sink }
  }

  /// Installs the event stream failures are published to.
  pub(crate) fn set_event_stream(&self, stream: EventStream) {
    let previous = self.event_stream.with(|slot| slot.replace(stream));
    drop(previous);
  }

  /// Runs `task` here with the next tick. A scheduler that has closed drops it.
  pub(super) fn execute_at_next_tick(this: &Arc<Self>, task: impl Fn() + Send + Sync + 'static) {
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(FnSchedulerTask::new(task)) as Box<dyn SchedulerTask>);
    let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(this)) as Box<dyn TaskExecutor>);
    // No delay at all would run the task on the stack of the caller.
    drop(this.dispatcher.scheduler().schedule_once(Duration::from_nanos(1), task, executor));
  }

  fn publish(&self, error: Error) {
    with_quiet_drop(error, |error| {
      let stream = self.event_stream.with(|stream| stream.clone());
      if let Some(stream) = stream {
        DispatchFailureReporting::report(&stream, error.clone());
      }
      let sink = self.event_sink.with(|sink| sink.clone());
      if let Some(sink) = sink {
        sink.publish(error);
      }
    });
  }
}

impl TaskExecutor for DispatcherTaskExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.dispatcher.takes_scheduled_work() {
      self.dispatcher.execute(task)
    } else {
      self.dispatcher.invocation(task).run();
      Ok(())
    }
  }

  fn report_failure(&self, message: Option<&str>) {
    self.publish(Error::without_cause(DISPATCHER_LOG_SOURCE.to_string(), ACTOR_LOG_CLASS, message));
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    // `reportFailure` logs `t.getMessage` with source `getClass.getName`
    // (`dispatch/AbstractDispatcher.scala:220-224`).
    let mut error = Error::with_cause_and_message(
      cause_type.to_string(),
      message.map(ToString::to_string),
      DISPATCHER_LOG_SOURCE.to_string(),
      ACTOR_LOG_CLASS,
      message,
    );
    if let Some(cause) = cause {
      error = error.with_captured_cause(ErrorCause::from_payload(cause));
    }
    self.publish(error);
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, cause: Option<Box<dyn Any + Send>>) {
    // `TaskInvocation.run` logs with source `"TaskInvocation"`
    // (`dispatch/AbstractDispatcher.scala:55-64`).
    let mut error = Error::with_cause_and_message(
      cause_type.to_string(),
      message.map(ToString::to_string),
      TASK_INVOCATION_LOG_SOURCE.to_string(),
      ACTOR_LOG_CLASS,
      message,
    );
    if let Some(cause) = cause {
      error = error.with_captured_cause(ErrorCause::from_payload(cause));
    }
    self.publish(error);
  }

  fn detour(&self) -> Option<&Detour> {
    self.dispatcher.detour()
  }
}
