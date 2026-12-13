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

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  any,
  any::{Any, TypeId},
};

use fraktor_actor_port::{sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use super::{
  DispatcherExecutionContext, DISPATCHER_LOG_SOURCE, EXECUTE_TASK_REJECTED_TWICE, TASK_INVOCATION_LOG_SOURCE,
};
use crate::kernel::{
  actor::{
    logging::{EventSink, LogEvent, LogLevel},
    scheduler::TaskExecutor,
  },
  execution_host::catch_unwind,
  sync::{Arc, LockCell, SpinLockFactory, Weak},
};
#[derive(Debug, PartialEq, Eq)]
struct Recorded {
  level: LogLevel,
  source: String,
  message: Option<String>,
  cause_name: Option<String>,
  cause_message: Option<String>,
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
      cause_message: event.cause_message().map(ToString::to_string),
      cause_is_str: event.cause_type_id() == Some(TypeId::of::<&'static str>()),
    });
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

type TaskQueue = Arc<Mutex<Vec<Box<dyn FnOnce() + Send>>>>;

struct RecordingFactory {
  created: Arc<AtomicUsize>,
  refuse_count: Arc<AtomicUsize>,
  queued: TaskQueue,
}

struct RecordingExecutor {
  refuse_count: Arc<AtomicUsize>,
  queued: TaskQueue,
  shutdown: Arc<AtomicUsize>,
}

impl DispatcherExecutorFactory for RecordingFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.fetch_add(1, Ordering::Relaxed);
    Box::new(RecordingExecutor {
      refuse_count: Arc::clone(&self.refuse_count),
      queued: Arc::clone(&self.queued),
      shutdown: Arc::new(AtomicUsize::new(0)),
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for RecordingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    if self.shutdown.load(Ordering::Acquire) > 0 {
      return Err(RejectedExecution::new(task));
    }
    let left = self.refuse_count.load(Ordering::Acquire);
    if left > 0 {
      self.refuse_count.fetch_sub(1, Ordering::AcqRel);
      return Err(RejectedExecution::new(task));
    }
    self.queued.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {
    self.shutdown.fetch_add(1, Ordering::Release);
  }
}

fn context_with_sink(
  factory: Option<Arc<dyn DispatcherExecutorFactory>>,
) -> (Arc<DispatcherExecutionContext>, Arc<RecordingSink>) {
  let sink = Arc::new(RecordingSink::default());
  let slot: Arc<LockCell<Option<Arc<dyn EventSink>>>> =
    Arc::new(LockCell::new(SpinLockFactory.new_lock(), "test::event_sink", Some(sink.clone() as Arc<dyn EventSink>)));
  let ctx =
    Arc::new(DispatcherExecutionContext::new(String::from("sys-default"), Weak::new(), slot, factory, Weak::new()));
  (ctx, sink)
}

#[test]
fn report_failure_uses_dispatcher_class_name_as_log_source() {
  let (ctx, sink) = context_with_sink(None);
  let cause: Box<dyn Any + Send> = Box::new("TEST");
  ctx.report_failure(Some("plain"));
  ctx.report_failure_with_cause(Some("TEST"), any::type_name::<&'static str>(), Some(cause));

  let events = sink.events.lock();
  assert_eq!(events.len(), 2);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("plain"));
  assert_eq!(events[0].cause_name, None);
  assert_eq!(events[0].cause_message, None);
  assert_eq!(events[1].level, LogLevel::Error);
  assert_eq!(events[1].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[1].message.as_deref(), Some("TEST"));
  assert_eq!(events[1].cause_name.as_deref(), Some(core::any::type_name::<&'static str>()));
  assert_eq!(events[1].cause_message.as_deref(), Some("TEST"));
  assert!(events[1].cause_is_str);
}

#[test]
fn runs_inline_when_boundary_has_no_executor_factory() {
  let (ctx, _sink) = context_with_sink(None);
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);
  ctx.execute(Box::new(move || *flag.lock() = true));
  assert!(*ran.lock());
}

#[test]
fn submits_to_boundary_executor_and_retries_once_on_rejection() {
  let created = Arc::new(AtomicUsize::new(0));
  let refuse_count = Arc::new(AtomicUsize::new(1));
  let queued = Arc::new(Mutex::new(Vec::new()));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::clone(&refuse_count),
    queued: Arc::clone(&queued),
  });
  let (ctx, _sink) = context_with_sink(Some(factory));

  assert_eq!(created.load(Ordering::Relaxed), 0, "executor must be created lazily");
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);
  ctx.execute(Box::new(move || *flag.lock() = true));

  assert_eq!(created.load(Ordering::Relaxed), 1);
  assert!(!*ran.lock(), "task must not run inline on the caller when an executor exists");
  let task = queued.lock().pop().expect("task was queued after one retry");
  task();
  assert!(*ran.lock());
}

#[test]
fn shutdown_before_first_execute_does_not_create_executor() {
  let created = Arc::new(AtomicUsize::new(0));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::new(Mutex::new(Vec::new())),
  });
  let (ctx, _sink) = context_with_sink(Some(factory));
  ctx.shutdown();
  assert_eq!(created.load(Ordering::Relaxed), 0);
}

#[test]
fn task_panic_is_caught_and_reported_as_task_invocation_error() {
  let (ctx, sink) = context_with_sink(None);
  ctx.execute(Box::new(|| panic!("task exploded")));

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, TASK_INVOCATION_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("task exploded"));
  assert_eq!(events[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert!(events[0].cause_is_str);
}

#[test]
fn double_rejection_reports_dispatcher_error_and_panics() {
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::new(AtomicUsize::new(0)),
    refuse_count: Arc::new(AtomicUsize::new(2)),
    queued: Arc::new(Mutex::new(Vec::new())),
  });
  let (ctx, sink) = context_with_sink(Some(factory));

  let result = catch_unwind(|| {
    ctx.execute(Box::new(|| {}));
  });
  assert!(result.is_err(), "double rejection must panic as Pekko throws RejectedExecutionException");

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some(EXECUTE_TASK_REJECTED_TWICE));
}

#[test]
fn context_releases_without_arc_cycles() {
  let (ctx, _sink) = context_with_sink(None);
  let weak = Arc::downgrade(&ctx);
  drop(ctx);
  assert!(weak.upgrade().is_none());
}

#[test]
fn pool_backed_context_without_boundary_factory_rejects_after_manual_is_gone() {
  let (ctx, sink) = context_with_sink(None);
  ctx.mark_pool_backed();
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);

  let result = catch_unwind(|| {
    ctx.execute(Box::new(move || *flag.lock() = true));
  });
  assert!(result.is_err(), "pool-backed context must reject rather than fall back to inline after drop");
  assert!(!*ran.lock(), "task must not run inline when manual is gone");

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some(EXECUTE_TASK_REJECTED_TWICE));
}
