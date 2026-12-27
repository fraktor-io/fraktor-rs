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
use alloc::vec::Vec;
use core::any::Any;
use fraktor_actor_port::{thread::NoThread, ExecutionFailure, RejectedExecution, Runnable};

use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use spin::Mutex;

use crate::kernel::actor::scheduler::{Cancellable, FnSchedulerTask, InlineTaskExecutor, TaskExecutor, TaskHolder};
use crate::kernel::sync::Arc;

use alloc::string::String;
use core::any;
struct RecordingExecutor {
  submitted: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
}

impl RecordingExecutor {
  fn new() -> Self {
    Self { submitted: Mutex::new(Vec::new()) }
  }

  fn pending_count(&self) -> usize {
    self.submitted.lock().len()
  }

  fn drain(&self) {
    let tasks: Vec<_> = self.submitted.lock().drain(..).collect();
    for task in tasks {
      task();
    }
  }
}

impl TaskExecutor for RecordingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.submitted.lock().push(task);
    Ok(())
  }
}

#[test]
fn cancel_before_execute_runs_cancel_callback_via_executor_and_blocks_execution() {
  let runs = Arc::new(AtomicUsize::new(0));
  let cancels = Arc::new(AtomicUsize::new(0));
  let runs_for_task = Arc::clone(&runs);
  let cancels_for_task = Arc::clone(&cancels);

  let task = Arc::new(FnSchedulerTask::with_on_cancel(
    move || {
      runs_for_task.fetch_add(1, Ordering::SeqCst);
    },
    move || {
      cancels_for_task.fetch_add(1, Ordering::SeqCst);
    },
  ));
  let executor = Arc::new(RecordingExecutor::new());
  let holder = TaskHolder::new(task, 5, Arc::clone(&executor) as Arc<dyn TaskExecutor>);

  assert!(!holder.is_cancelled());
  assert!(holder.cancel());
  assert!(holder.is_cancelled());
  assert!(!holder.cancel());
  assert!(!holder.execute_task_with_catcher(None));

  // Callback is dispatched through TaskExecutor, not run synchronously inside cancel().
  assert_eq!(cancels.load(Ordering::SeqCst), 0);
  assert_eq!(executor.pending_count(), 1);

  executor.drain();
  assert_eq!(cancels.load(Ordering::SeqCst), 1);
  assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[test]
fn execute_before_cancel_runs_task_once_and_rejects_subsequent_cancel() {
  let runs = Arc::new(AtomicUsize::new(0));
  let cancels = Arc::new(AtomicUsize::new(0));
  let runs_for_task = Arc::clone(&runs);
  let cancels_for_task = Arc::clone(&cancels);

  let task = Arc::new(FnSchedulerTask::with_on_cancel(
    move || {
      runs_for_task.fetch_add(1, Ordering::SeqCst);
    },
    move || {
      cancels_for_task.fetch_add(1, Ordering::SeqCst);
    },
  ));
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let holder = TaskHolder::new(task, 3, executor);

  assert!(holder.execute_task_with_catcher(None));
  assert!(!holder.execute_task_with_catcher(None));
  assert!(!holder.cancel());
  assert!(!holder.is_cancelled());
  assert_eq!(runs.load(Ordering::SeqCst), 1);
  assert_eq!(cancels.load(Ordering::SeqCst), 0);
}

#[test]
fn run_on_close_directly_runs_only_pending_run_on_close_tasks() {
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  let normal_runs = Arc::new(AtomicUsize::new(0));
  let normal_runs_clone = Arc::clone(&normal_runs);
  let normal = TaskHolder::new(
    Arc::new(FnSchedulerTask::new(move || {
      normal_runs_clone.fetch_add(1, Ordering::SeqCst);
    })),
    1,
    Arc::clone(&executor),
  );
  assert!(!normal.runs_on_close());
  assert!(normal.run_on_close_with_catcher(None).is_none());
  assert_eq!(normal_runs.load(Ordering::SeqCst), 0);

  let close_runs = Arc::new(AtomicUsize::new(0));
  let close_runs_clone = Arc::clone(&close_runs);
  let on_close = TaskHolder::new(
    Arc::new(FnSchedulerTask::run_on_close(move || {
      close_runs_clone.fetch_add(1, Ordering::SeqCst);
    })),
    2,
    Arc::clone(&executor),
  );
  assert!(on_close.runs_on_close());
  assert!(matches!(on_close.run_on_close_with_catcher(None), Some(RunOutcome::Completed)));
  assert!(on_close.run_on_close_with_catcher(None).is_none());
  assert!(!on_close.execute_task_with_catcher(None));
  assert!(!on_close.cancel());
  assert_eq!(close_runs.load(Ordering::SeqCst), 1);

  let cancelled_runs = Arc::new(AtomicUsize::new(0));
  let cancelled_runs_clone = Arc::clone(&cancelled_runs);
  let cancelled_on_close = TaskHolder::new(
    Arc::new(FnSchedulerTask::run_on_close(move || {
      cancelled_runs_clone.fetch_add(1, Ordering::SeqCst);
    })),
    2,
    executor,
  );
  assert!(cancelled_on_close.cancel());
  assert!(cancelled_on_close.run_on_close_with_catcher(None).is_none());
  assert_eq!(cancelled_runs.load(Ordering::SeqCst), 0);
}

#[test]
fn ticks_can_be_read_and_updated() {
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let holder = TaskHolder::new(Arc::new(FnSchedulerTask::new(|| {})), 42, executor);
  assert_eq!(holder.ticks(), 42);
  holder.set_ticks(7);
  assert_eq!(holder.ticks(), 7);
}

struct FailingCatcher;

impl FailureCatcher for FailingCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Failed {
      message: Some("close failed".into()),
      cause_type: any::type_name::<&'static str>(),
      payload: Some(Box::new("close failed")),
    }
  }
}

#[derive(Default)]
struct CauseRecordingExecutor {
  reported: Mutex<Vec<(String, &'static str, bool)>>,
}

impl TaskExecutor for CauseRecordingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let is_str = cause.is_some_and(|cause| cause.downcast_ref::<&'static str>().is_some());
    self.reported.lock().push((message.unwrap_or_default().into(), cause_type, is_str));
  }
}

#[test]
fn a_failing_run_on_close_task_returns_its_cause_instead_of_reporting_it_to_its_executor() {
  let executor = Arc::new(CauseRecordingExecutor::default());
  let holder =
    TaskHolder::new(Arc::new(FnSchedulerTask::run_on_close(|| {})), 1, Arc::clone(&executor) as Arc<dyn TaskExecutor>);
  let catcher: Arc<dyn FailureCatcher> = Arc::new(FailingCatcher);

  let Some(RunOutcome::Failed { message, cause_type, payload }) = holder.run_on_close_with_catcher(Some(&catcher))
  else {
    panic!("the failing close task must return its failure");
  };

  assert_eq!(message, Some("close failed".into()));
  assert_eq!(cause_type, core::any::type_name::<&'static str>());
  assert!(payload.is_some_and(|cause| cause.downcast_ref::<&'static str>().is_some()));
  assert!(executor.reported.lock().is_empty());
}

#[test]
fn cancellation_handle_does_not_form_reference_cycle_when_stored_inside_task() {
  struct DropSentinel(Arc<AtomicBool>);
  impl Drop for DropSentinel {
    fn drop(&mut self) {
      self.0.store(true, Ordering::SeqCst);
    }
  }

  type CancellableSlot = Arc<Mutex<Option<Arc<dyn Cancellable>>>>;
  let dropped = Arc::new(AtomicBool::new(false));
  let sentinel = DropSentinel(Arc::clone(&dropped));
  let slot: CancellableSlot = Arc::new(Mutex::new(None));
  let slot_in_task = Arc::clone(&slot);
  let task = Arc::new(FnSchedulerTask::new(move || {
    let _keep = (&sentinel, &slot_in_task);
  }));
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let holder = Arc::new(TaskHolder::new(task, 5, executor));
  let handle = holder.cancellation_handle();

  // Store the cancellation handle inside state retained by the task closure,
  // mirroring `AskState.reservation -> cancellable`.
  *slot.lock() = Some(Arc::clone(&handle));
  drop(slot);

  // Dropping the scheduler's strong holder must reclaim the task without
  // explicit `cancel()` or `discard()`.
  drop(holder);
  assert!(dropped.load(Ordering::SeqCst), "task must be dropped without a reference cycle");
  assert!(!handle.is_cancelled());
  assert!(!handle.cancel());
}

#[test]
fn cancellation_handle_preserves_is_cancelled_after_holder_drops() {
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let holder = Arc::new(TaskHolder::new(Arc::new(FnSchedulerTask::new(|| {})), 5, executor));
  let handle = holder.cancellation_handle();

  assert!(handle.cancel());
  assert!(handle.is_cancelled());
  drop(holder);
  assert!(handle.is_cancelled());
  assert!(!handle.cancel());
}

/// The text of a failure and the type of its cause.
type Reported = (Option<String>, &'static str);

/// How an executor fails.
type Fails = fn(Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure>;

/// Fails to run any task, and records what it has to report.
struct FailingExecutor {
  fails: Fails,
  reported: Mutex<Vec<Reported>>,
}

impl TaskExecutor for FailingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    (self.fails)(task)
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    self.reported.lock().push((message.map(String::from), cause_type));
  }
}

/// Runs the body and reports that it ended.
struct PassingCatcher;

impl FailureCatcher for PassingCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

/// `LightArrayRevolverScheduler.scala:403-414, 426-432`: the timer thread gives the
/// exception of `execute` to `reportFailure` and goes on.
#[test]
fn a_failure_of_the_executor_is_reported_to_it_when_a_task_is_due_or_cancelled() {
  let rejects = (
    (|task| Err(RejectedExecution::new(Runnable::from_boxed(task)).into())) as Fails,
    "the executor refused the task",
    any::type_name::<RejectedExecution>(),
  );
  let lacks_threads = (
    (|_| Err(NoThread::new("none is left".into()).into())) as Fails,
    "unable to start a thread: none is left",
    any::type_name::<NoThread>(),
  );
  let catcher: Arc<dyn FailureCatcher> = Arc::new(PassingCatcher);
  for (fails, text, cause_type) in [rejects, lacks_threads] {
    for catcher in [None, Some(&catcher)] {
      let executor = Arc::new(FailingExecutor { fails, reported: Mutex::default() });
      let holder = || {
        let task = Arc::new(FnSchedulerTask::new(|| panic!("no executor runs the task")));
        TaskHolder::new(task, 1, Arc::clone(&executor) as Arc<dyn TaskExecutor>).with_catcher(catcher.cloned())
      };
      assert!(!holder().execute_task_with_catcher(None), "the task did not get to its executor");
      assert!(holder().cancel(), "the task is cancelled all the same");
      let report = (Some(String::from(text)), cause_type);
      assert_eq!(executor.reported.lock().as_slice(), [report.clone(), report]);
    }
  }
}
