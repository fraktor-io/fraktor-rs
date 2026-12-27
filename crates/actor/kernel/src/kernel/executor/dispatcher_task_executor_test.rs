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

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::Any;

use spin::Mutex;

use super::{DispatcherExecutionContext, DispatcherTaskExecutor};
use crate::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use crate::kernel::actor::scheduler::{TaskExecutor, WeakScheduler};
use crate::kernel::executor::dispatcher_execution_context::{DISPATCHER_LOG_SOURCE, TASK_INVOCATION_LOG_SOURCE};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

use core::any;
use core::any::TypeId;
#[derive(Debug, PartialEq, Eq)]
struct Recorded {
  level: LogLevel,
  source: String,
  message: Option<String>,
  cause_name: Option<String>,
  cause_is_str: bool,
}

#[derive(Default)]
struct RecordingSink {
  events: Mutex<Vec<Recorded>>,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    self.events.lock().push(Recorded {
      level: event.level(),
      source: event.log_source().to_string(),
      message: event.message().map(ToString::to_string),
      cause_name: event.cause_name().map(ToString::to_string),
      cause_is_str: event.cause_type_id() == Some(TypeId::of::<&'static str>()),
    });
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn executor_with_sink() -> (DispatcherTaskExecutor, Arc<RecordingSink>) {
  let sink = Arc::new(RecordingSink::default());
  let slot: Arc<LockCell<Option<Arc<dyn EventSink>>>> =
    Arc::new(LockCell::new(SpinLockFactory.new_lock(), "test::event_sink", Some(sink.clone() as Arc<dyn EventSink>)));
  let dispatcher = DispatcherExecutionContext::new(
    String::from("sys-default"),
    Arc::clone(&slot),
    None,
    WeakScheduler::wheel(Weak::new()),
    Arc::new(SpinLockFactory),
  );
  (DispatcherTaskExecutor::new(Arc::new(dispatcher), slot), sink)
}

#[test]
fn reports_a_failure_with_its_cause_as_one_error_from_the_default_dispatcher() {
  let (executor, sink) = executor_with_sink();

  let cause: Box<dyn Any + Send> = Box::new("TEST");
  executor.report_failure_with_cause(Some("TEST"), any::type_name::<&'static str>(), Some(cause));

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("TEST"));
  assert_eq!(events[0].cause_name.as_deref(), Some(core::any::type_name::<&'static str>()));
  assert!(events[0].cause_is_str);
}

#[test]
fn reports_a_failure_without_a_cause_as_an_error_without_a_cause() {
  let (executor, sink) = executor_with_sink();

  executor.report_failure(Some("TEST"));

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("TEST"));
  assert_eq!(events[0].cause_name, None);
}

#[test]
fn reports_a_task_failure_as_one_error_from_task_invocation() {
  let (executor, sink) = executor_with_sink();

  let cause: Box<dyn Any + Send> = Box::new("TASK-BOOM");
  executor.report_task_failure(Some("TASK-BOOM"), any::type_name::<&'static str>(), Some(cause));

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, TASK_INVOCATION_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("TASK-BOOM"));
  assert_eq!(events[0].cause_name.as_deref(), Some(core::any::type_name::<&'static str>()));
  assert!(events[0].cause_is_str);
}

#[test]
fn runs_submitted_work_inline_without_threads() {
  let (executor, _sink) = executor_with_sink();
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);

  executor.execute(Box::new(move || *flag.lock() = true)).expect("the executor takes the task");

  assert!(*ran.lock());
}

#[test]
fn inline_panic_logs_one_error_with_cause() {
  let (executor, sink) = executor_with_sink();

  executor
    .execute(Box::new(|| {
      panic!("scheduled task boom");
    }))
    .expect("the executor takes the task");

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].message.as_deref(), Some("scheduled task boom"));
  assert_eq!(events[0].cause_name.as_deref(), Some(core::any::type_name::<&'static str>()));
  assert!(events[0].cause_is_str);
}
