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

use fraktor_actor_port::{
  sync::LockFactory, thread::NoThread, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure,
  RejectedExecution, Runnable,
};
use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use super::{
  DispatcherExecutionContext, DISPATCHER_LOG_SOURCE, EXECUTE_TASK_REJECTED_TWICE, TASK_INVOCATION_LOG_SOURCE,
};
use crate::kernel::{
  actor::{
    logging::{EventSink, LogEvent, LogLevel},
    scheduler::{TaskExecutor, WeakScheduler},
  },
  dispatch::{
    pool::{LazyDispatcherExecutor, LazyDispatcherPrerequisites},
    DEFAULT_SHUTDOWN_TIMEOUT,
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

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

type TaskQueue = Arc<Mutex<Vec<Runnable>>>;

struct RecordingFactory {
  created: Arc<AtomicUsize>,
  refuse_count: Arc<AtomicUsize>,
  queued: TaskQueue,
  shutdowns: Arc<AtomicUsize>,
  on_create: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct RecordingExecutor {
  refuse_count: Arc<AtomicUsize>,
  queued: TaskQueue,
  shutdown: Arc<AtomicUsize>,
  total_shutdowns: Arc<AtomicUsize>,
}

impl DispatcherExecutorFactory for RecordingFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.fetch_add(1, Ordering::Relaxed);
    let hook = self.on_create.lock().take();
    if let Some(hook) = hook {
      hook();
    }
    Box::new(RecordingExecutor {
      refuse_count: Arc::clone(&self.refuse_count),
      queued: Arc::clone(&self.queued),
      shutdown: Arc::new(AtomicUsize::new(0)),
      total_shutdowns: Arc::clone(&self.shutdowns),
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for RecordingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.shutdown.load(Ordering::Acquire) > 0 {
      return Err(RejectedExecution::new(task).into());
    }
    let left = self.refuse_count.load(Ordering::Acquire);
    if left > 0 {
      self.refuse_count.fetch_sub(1, Ordering::AcqRel);
      return Err(RejectedExecution::new(task).into());
    }
    self.queued.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {
    self.shutdown.fetch_add(1, Ordering::Release);
    self.total_shutdowns.fetch_add(1, Ordering::Release);
  }
}

fn context_with_sink(
  factory: Option<Arc<dyn DispatcherExecutorFactory>>,
) -> (Arc<DispatcherExecutionContext>, Arc<RecordingSink>) {
  let sink = Arc::new(RecordingSink::default());
  let slot: Arc<LockCell<Option<Arc<dyn EventSink>>>> =
    Arc::new(LockCell::new(SpinLockFactory.new_lock(), "test::event_sink", Some(sink.clone() as Arc<dyn EventSink>)));
  let ctx = Arc::new(DispatcherExecutionContext::new(
    String::from("sys-default"),
    slot,
    factory,
    WeakScheduler::wheel(Weak::new()),
    Arc::new(SpinLockFactory),
  ));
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
  ctx.execute(Box::new(move || *flag.lock() = true)).expect("the executor takes the task");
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
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(None),
  });
  let (ctx, _sink) = context_with_sink(Some(factory));

  assert_eq!(created.load(Ordering::Relaxed), 0, "executor must be created lazily");
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);
  ctx.execute(Box::new(move || *flag.lock() = true)).expect("the executor takes the task");

  assert_eq!(created.load(Ordering::Relaxed), 1);
  assert!(!*ran.lock(), "task must not run inline on the caller when an executor exists");
  let task = queued.lock().pop().expect("task was queued after one retry");
  task.run();
  assert!(*ran.lock());
}

#[test]
fn shutdown_before_first_execute_does_not_create_executor() {
  let created = Arc::new(AtomicUsize::new(0));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::new(Mutex::new(Vec::new())),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(None),
  });
  let (ctx, _sink) = context_with_sink(Some(factory));
  ctx.shutdown();
  assert_eq!(created.load(Ordering::Relaxed), 0);
}

#[test]
fn task_panic_is_caught_and_reported_as_task_invocation_error() {
  let (ctx, sink) = context_with_sink(None);
  ctx.execute(Box::new(|| panic!("task exploded"))).expect("the executor takes the task");

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, TASK_INVOCATION_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some("task exploded"));
  assert_eq!(events[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert!(events[0].cause_is_str);
}

#[test]
fn a_task_refused_twice_is_logged_once_and_comes_back() {
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::new(AtomicUsize::new(0)),
    refuse_count: Arc::new(AtomicUsize::new(2)),
    queued: Arc::new(Mutex::new(Vec::new())),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(None),
  });
  let (ctx, sink) = context_with_sink(Some(factory));

  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);
  let result = catch_unwind(|| {
    ctx.execute(Box::new(move || {
      count.fetch_add(1, Ordering::Release);
    }))
  });
  let Ok(Err(ExecutionFailure::Rejected(refused))) = result else {
    panic!("the refusal comes back as an error, as Pekko throws RejectedExecutionException");
  };
  refused.into_task().run();
  assert_eq!(ran.load(Ordering::Acquire), 1, "the refusal hands the task back");

  let events = sink.events.lock();
  assert_eq!(events.len(), 1);
  assert_eq!(events[0].level, LogLevel::Error);
  assert_eq!(events[0].source, DISPATCHER_LOG_SOURCE);
  assert_eq!(events[0].message.as_deref(), Some(EXECUTE_TASK_REJECTED_TWICE));
}

/// The timer thread of Pekko hands the exception of a dispatcher that refuses a
/// task to `reportFailure` and goes on (`LightArrayRevolverScheduler.scala:403-414`).
#[test]
fn a_refused_task_is_reported_to_its_dispatcher_without_unwinding() {
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::new(AtomicUsize::new(0)),
    refuse_count: Arc::new(AtomicUsize::new(2)),
    queued: Arc::new(Mutex::new(Vec::new())),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(None),
  });
  let (ctx, sink) = context_with_sink(Some(factory));

  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);
  ctx.execute_or_report(Box::new(move || {
    count.fetch_add(1, Ordering::Release);
  }));

  assert_eq!(ran.load(Ordering::Acquire), 0, "the executor refused the task twice");

  let events = sink.events.lock();
  let reported: Vec<_> = events.iter().map(|event| (event.source.as_str(), event.message.as_deref())).collect();
  assert_eq!(
    reported,
    [
      (DISPATCHER_LOG_SOURCE, Some(EXECUTE_TASK_REJECTED_TWICE)),
      (DISPATCHER_LOG_SOURCE, Some("the executor refused the task")),
    ]
  );
  for event in events.iter() {
    assert_eq!(event.cause_name.as_deref(), Some(any::type_name::<RejectedExecution>()));
  }
}

#[test]
fn context_releases_without_arc_cycles() {
  let (ctx, _sink) = context_with_sink(None);
  let weak = Arc::downgrade(&ctx);
  drop(ctx);
  assert!(weak.upgrade().is_none());
}

/// The default dispatcher that the system made takes tasks after the system is
/// gone, and never runs them on the caller (#2699).
#[test]
fn context_holds_the_installed_default_dispatcher_after_its_system_is_gone() {
  let queued = Arc::new(Mutex::new(Vec::new()));
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::new(AtomicUsize::new(0)),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::clone(&queued),
    shutdowns: Arc::clone(&shutdowns),
    on_create: Mutex::new(None),
  });
  let (ctx, sink) = context_with_sink(None);
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("sys-default"),
    factory,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
  );
  let weak = Arc::downgrade(&dispatcher);
  ctx.install_default(dispatcher);
  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);

  ctx.execute(Box::new(move || *flag.lock() = true)).expect("the executor takes the task");

  assert!(!*ran.lock(), "the task must not run inline on the caller");
  let task = queued.lock().pop().expect("the dispatcher took the task");
  task.run();
  assert!(*ran.lock());
  assert_eq!(shutdowns.load(Ordering::Acquire), 1, "without a scheduler the executor shuts down with its last task");
  assert!(sink.events.lock().is_empty(), "nothing was refused");
  drop(ctx);
  assert!(weak.upgrade().is_none(), "the context releases the dispatcher without Arc cycles");
}

/// A task that the executor took and then drops without running it leaves its
/// dispatcher as one that ran does, so nothing keeps the dispatcher (#2699).
#[test]
fn an_accepted_task_dropped_without_running_releases_its_dispatcher() {
  let queued = Arc::new(Mutex::new(Vec::new()));
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::new(AtomicUsize::new(0)),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::clone(&queued),
    shutdowns: Arc::clone(&shutdowns),
    on_create: Mutex::new(None),
  });
  let (ctx, sink) = context_with_sink(None);
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("sys-default"),
    factory,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
  );
  let weak = Arc::downgrade(&dispatcher);
  ctx.install_default(dispatcher);
  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);

  ctx
    .execute(Box::new(move || {
      count.fetch_add(1, Ordering::Release);
    }))
    .expect("the executor takes the task");
  drop(ctx);
  assert!(weak.upgrade().is_some(), "the task that waits keeps its dispatcher");
  assert_eq!(shutdowns.load(Ordering::Acquire), 0, "the task that waits keeps the executor");

  let dropped = queued.lock().pop().expect("the dispatcher took the task");
  drop(dropped);

  assert_eq!(ran.load(Ordering::Acquire), 0);
  assert_eq!(shutdowns.load(Ordering::Acquire), 1, "the executor shuts down once its last task is gone");
  assert!(weak.upgrade().is_none(), "a dropped task releases its dispatcher without Arc cycles");
  assert!(sink.events.lock().is_empty(), "nothing was refused");
}

#[test]
fn pinned_context_uses_create_pinned_and_shuts_down_without_arc_cycles() {
  let created = Arc::new(AtomicUsize::new(0));
  let queued = Arc::new(Mutex::new(Vec::new()));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::clone(&queued),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(None),
  });
  let (root, _sink) = context_with_sink(None);
  let lazy = LazyDispatcherExecutor::pinned(
    String::from("sys-pinned"),
    Arc::clone(&factory),
    None,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
  );
  let weak_lazy = Arc::downgrade(&lazy);
  let pinned_ctx = Arc::new(root.on_pinned(lazy));
  let weak_ctx = Arc::downgrade(&pinned_ctx);

  pinned_ctx.execute(Box::new(|| {})).expect("the executor takes the task");
  assert_eq!(created.load(Ordering::Relaxed), 1);
  let task = queued.lock().pop().expect("task queued on pinned executor");
  task.run();

  root.shutdown();
  drop(pinned_ctx);
  assert!(weak_ctx.upgrade().is_none(), "pinned context must release without Arc cycles");
  assert!(weak_lazy.upgrade().is_none(), "pinned lazy executor must release without Arc cycles");
}

#[test]
fn pinned_context_survives_shutdown_during_create_pinned_without_panicking() {
  let created = Arc::new(AtomicUsize::new(0));
  let queued = Arc::new(Mutex::new(Vec::new()));
  let (root, sink) = context_with_sink(None);
  let root_weak = Arc::downgrade(&root);
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::clone(&queued),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    on_create: Mutex::new(Some(Box::new(move || {
      root_weak.upgrade().expect("root context alive").shutdown();
    }))),
  });
  let lazy = LazyDispatcherExecutor::pinned(
    String::from("sys-pinned"),
    Arc::clone(&factory),
    None,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
  );
  let weak_lazy = Arc::downgrade(&lazy);
  let pinned_ctx = Arc::new(root.on_pinned(lazy));
  let weak_ctx = Arc::downgrade(&pinned_ctx);

  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);
  pinned_ctx.execute(Box::new(move || *flag.lock() = true)).expect("the executor takes the task");

  assert_eq!(created.load(Ordering::Relaxed), 2, "stale creation retired and fresh pinned executor created");
  assert!(sink.events.lock().is_empty(), "must not report executeTask was rejected twice");
  let task = queued.lock().pop().expect("task queued on recreated pinned executor");
  task.run();
  assert!(*ran.lock());

  drop(pinned_ctx);
  assert!(weak_ctx.upgrade().is_none(), "pinned context must release without Arc cycles");
  assert!(weak_lazy.upgrade().is_none(), "pinned lazy executor must release without Arc cycles");
}

#[test]
fn dropping_pinned_context_keeps_executor_alive_until_accepted_task_finishes() {
  let created = Arc::new(AtomicUsize::new(0));
  let queued = Arc::new(Mutex::new(Vec::new()));
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(RecordingFactory {
    created: Arc::clone(&created),
    refuse_count: Arc::new(AtomicUsize::new(0)),
    queued: Arc::clone(&queued),
    shutdowns: Arc::clone(&shutdowns),
    on_create: Mutex::new(None),
  });
  let (root, _sink) = context_with_sink(None);
  let lazy = LazyDispatcherExecutor::pinned(
    String::from("sys-pinned"),
    Arc::clone(&factory),
    None,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
  );
  let weak_lazy = Arc::downgrade(&lazy);
  let pinned_ctx = Arc::new(root.on_pinned(lazy));
  let weak_ctx = Arc::downgrade(&pinned_ctx);

  let ran = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&ran);
  let observed_shutdowns = Arc::new(AtomicUsize::new(usize::MAX));
  let observed = Arc::clone(&observed_shutdowns);
  let shutdowns_in_task = Arc::clone(&shutdowns);
  pinned_ctx
    .execute(Box::new(move || {
      observed.store(shutdowns_in_task.load(Ordering::Acquire), Ordering::Release);
      *flag.lock() = true;
    }))
    .expect("the executor takes the task");
  assert_eq!(created.load(Ordering::Relaxed), 1);

  drop(pinned_ctx);
  assert!(weak_ctx.upgrade().is_none(), "pinned context itself is dropped");
  assert!(weak_lazy.upgrade().is_some(), "accepted task keeps pinned dispatcher alive until it finishes");
  assert_eq!(shutdowns.load(Ordering::Acquire), 0, "dropping pinned context must not shut down executor mid-task");

  let task = queued.lock().pop().expect("task queued on pinned executor");
  task.run();
  assert!(*ran.lock());
  assert_eq!(observed_shutdowns.load(Ordering::Acquire), 0, "executor must stay alive while task runs");
  assert_eq!(shutdowns.load(Ordering::Acquire), 1, "executor shuts down once task ends and context is gone");
  assert!(weak_lazy.upgrade().is_none(), "pinned lazy executor releases without Arc cycles after task ends");
}

/// Keeps its tasks and gets no thread for them.
struct KeepingFactory(TaskQueue);

struct Keeping(TaskQueue);

impl DispatcherExecutorFactory for KeepingFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Keeping(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for Keeping {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().push(task);
    Err(NoThread::new("no thread is left".into()).into())
  }

  fn shutdown(&self) {}
}

/// The `OutOfMemoryError` of a thread leaves `execute` unlogged
/// (`Dispatcher.scala:103-118`, `AbstractDispatcher.scala:208-218`).
#[test]
fn a_task_kept_without_a_thread_comes_back_as_an_error_that_nobody_logs() {
  let kept = TaskQueue::default();
  let (ctx, sink) = context_with_sink(Some(Arc::new(KeepingFactory(Arc::clone(&kept)))));
  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);

  let result = catch_unwind(|| {
    ctx.execute(Box::new(move || {
      count.fetch_add(1, Ordering::Release);
    }))
  });

  let Ok(Err(ExecutionFailure::NoThread(refused))) = result else { panic!("the missing thread is an error") };
  assert_eq!(refused.to_string(), "unable to start a thread: no thread is left");
  assert!(sink.events.lock().is_empty(), "neither `executeTask` nor `unbatchedExecute` logs it");
  let task = kept.lock().pop().expect("the executor keeps the task");
  assert!(kept.lock().is_empty(), "the task was handed over once");
  task.run();
  assert_eq!(ran.load(Ordering::Acquire), 1);
}
