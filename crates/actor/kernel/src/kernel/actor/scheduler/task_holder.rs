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

//! CAS-backed task holder ensuring execution and cancellation are mutually exclusive.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::any::{self, Any};
use portable_atomic::{AtomicI32, AtomicU8, Ordering};

use super::wheel::WheelDue;
use super::{Cancellable, SchedulerTask, TaskExecutor};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_context::SubmitFailure;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "task_holder_test.rs"]
mod tests;

const STATE_PENDING: u8 = 0;
const STATE_EXECUTED: u8 = 1;
const STATE_CANCELLED: u8 = 2;

/// Holds a scheduled [`SchedulerTask`] and mediates execution vs. cancellation
/// via an atomic 3-state machine (`Pending` -> `Executed` | `Cancelled`).
///
/// Mirrors `LightArrayRevolverScheduler.TaskHolder` without `unsafe`: only the
/// thread winning the compare-and-exchange extracts the task from `task` and
/// dispatches it.
pub(crate) struct TaskHolder {
  state: Arc<AtomicU8>,
  ticks: AtomicI32,
  /// The time a task of [`due_at`](Self::due_at) is due.
  due: Option<WheelDue>,
  task: LockCell<Option<Arc<dyn SchedulerTask>>>,
  executor: Arc<dyn TaskExecutor>,
  catcher: Option<Arc<dyn FailureCatcher>>,
  runs_on_close: bool,
}

/// Acyclic cancellation handle referencing a [`TaskHolder`] weakly while
/// sharing its atomic state so `is_cancelled` stays accurate after drop.
struct TaskCancellation {
  holder: Weak<TaskHolder>,
  state: Arc<AtomicU8>,
}

impl Cancellable for TaskCancellation {
  fn cancel(&self) -> bool {
    self.holder.upgrade().is_some_and(|holder| holder.cancel())
  }

  fn is_cancelled(&self) -> bool {
    self.state.load(Ordering::Acquire) == STATE_CANCELLED
  }
}

impl TaskHolder {
  /// Creates a pending holder for `task` due in `ticks` ticks.
  pub(crate) fn new(task: Arc<dyn SchedulerTask>, ticks: i32, executor: Arc<dyn TaskExecutor>) -> Self {
    Self::pending(task, ticks, None, executor)
  }

  /// Creates a pending holder for `task` due at `due`, whenever the wheel
  /// takes it in.
  pub(crate) fn due_at(task: Arc<dyn SchedulerTask>, due: WheelDue, executor: Arc<dyn TaskExecutor>) -> Self {
    Self::pending(task, 0, Some(due), executor)
  }

  fn pending(task: Arc<dyn SchedulerTask>, ticks: i32, due: Option<WheelDue>, executor: Arc<dyn TaskExecutor>) -> Self {
    let runs_on_close = task.runs_on_close();
    Self {
      state: Arc::new(AtomicU8::new(STATE_PENDING)),
      ticks: AtomicI32::new(ticks),
      due,
      task: LockCell::new(SpinLockFactory.new_lock(), "TaskHolder::task", Some(task)),
      executor,
      catcher: None,
      runs_on_close,
    }
  }

  /// Returns an acyclic cancellation handle referencing this holder weakly.
  ///
  /// Callers that store the returned [`Cancellable`] inside state owned by the
  /// scheduled task (such as `AskState.reservation`) do not form an `Arc`
  /// reference cycle, while the scheduler retains strong ownership of the
  /// holder and its task.
  pub(crate) fn cancellation_handle(self: &Arc<Self>) -> Arc<dyn Cancellable> {
    Arc::from(Box::new(TaskCancellation { holder: Arc::downgrade(self), state: Arc::clone(&self.state) })
      as Box<dyn Cancellable>)
  }

  /// Attaches a failure catcher used to report `execute` panics to the
  /// executor (`LightArrayRevolverScheduler.scala:403-432`).
  pub(crate) fn with_catcher(mut self, catcher: Option<Arc<dyn FailureCatcher>>) -> Self {
    self.catcher = catcher;
    self
  }

  /// Returns the remaining tick count for this holder.
  pub(crate) fn ticks(&self) -> i32 {
    self.ticks.load(Ordering::Acquire)
  }

  /// Returns when a task of [`due_at`](Self::due_at) is due.
  pub(crate) fn due(&self) -> Option<WheelDue> {
    self.due
  }

  /// Updates the remaining tick count for this holder.
  pub(crate) fn set_ticks(&self, ticks: i32) {
    self.ticks.store(ticks, Ordering::Release);
  }

  /// Returns whether the held task should run synchronously on scheduler close.
  pub(crate) fn runs_on_close(&self) -> bool {
    self.runs_on_close
  }

  /// Attempts to transition `Pending -> Executed` and submit the task to its
  /// [`TaskExecutor`], routing any failure or panic of `execute` to
  /// `executor.report_failure_with_cause` (`LightArrayRevolverScheduler.scala:403-413`).
  pub(crate) fn execute_task_with_catcher(&self, catcher: Option<&Arc<dyn FailureCatcher>>) -> bool {
    if self.state.compare_exchange(STATE_PENDING, STATE_EXECUTED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.with(Option::take);
    if let Some(task) = task {
      catch_execute(
        catcher.or(self.catcher.as_ref()),
        &self.executor,
        Box::new(move || {
          task.run();
        }),
      )
    } else {
      false
    }
  }

  /// Synchronously runs the task during scheduler shutdown, routing panics
  /// through `catcher` when supplied so subsequent close tasks still execute.
  ///
  /// Returns `None` when the task did not run, and the outcome of the run
  /// otherwise: the scheduler, not the task's executor, logs a failure, as
  /// `LightArrayRevolverScheduler.close` does.
  pub(crate) fn run_on_close_with_catcher(&self, catcher: Option<&Arc<dyn FailureCatcher>>) -> Option<RunOutcome> {
    if !self.runs_on_close {
      return None;
    }
    if self.state.compare_exchange(STATE_PENDING, STATE_EXECUTED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return None;
    }
    // The task drops behind its run, which holds the failure for the log by then. It may panic as it
    // goes, as in `discard`.
    let task = DropOneByOne(self.task.with(Option::take));
    let run = task.as_ref()?;
    match catcher {
      | Some(catcher) => Some(catcher.run(&mut || run.run())),
      | None => {
        run.run();
        Some(RunOutcome::Completed)
      },
    }
  }

  /// Drops any pending task reference during shutdown or drop without running
  /// the task or its cancellation callback, breaking reference cycles. The task
  /// may panic as it goes, which keeps no other task from going.
  pub(crate) fn discard(&self) {
    let dropped = self.task.with(Option::take);
    ignore_unwind(|| drop(dropped));
  }
}

impl Cancellable for TaskHolder {
  fn cancel(&self) -> bool {
    if self.state.compare_exchange(STATE_PENDING, STATE_CANCELLED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.with(Option::take);
    if let Some(task) = task {
      catch_execute(
        self.catcher.as_ref(),
        &self.executor,
        Box::new(move || {
          task.cancelled();
        }),
      );
    }
    true
  }

  fn is_cancelled(&self) -> bool {
    self.state.load(Ordering::Acquire) == STATE_CANCELLED
  }
}

fn catch_execute(
  catcher: Option<&Arc<dyn FailureCatcher>>,
  executor: &Arc<dyn TaskExecutor>,
  task: Box<dyn FnOnce() + Send>,
) -> bool {
  let mut task = Some(task);
  let mut refusal = None;
  let mut hand_over = || {
    if let Some(task) = task.take() {
      refusal = executor.execute(task).err();
    }
  };
  let outcome = match catcher {
    | Some(catcher) => catcher.run(&mut hand_over),
    | None => match catch_unwind(hand_over) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: panic_message(payload.as_ref()),
        cause_type: panic_cause_type(payload.as_ref()),
        payload: Some(payload),
      },
    },
  };
  if let Some(refusal) = refusal {
    let (message, cause_type, cause) = SubmitFailure::Refused(refusal).into_parts();
    executor.report_failure_with_cause(message.as_deref(), cause_type, Some(cause));
    return false;
  }
  match outcome {
    | RunOutcome::Completed => true,
    | RunOutcome::Failed { message, cause_type, payload } => {
      executor.report_failure_with_cause(message.as_deref(), cause_type, payload);
      false
    },
  }
}

fn panic_message(payload: &(dyn Any + Send)) -> Option<String> {
  if let Some(msg) = payload.downcast_ref::<&'static str>() {
    return Some((*msg).to_string());
  }
  payload.downcast_ref::<String>().cloned()
}

fn panic_cause_type(payload: &(dyn Any + Send)) -> &'static str {
  if payload.downcast_ref::<&'static str>().is_some() {
    return any::type_name::<&str>();
  }
  if payload.downcast_ref::<String>().is_some() {
    return any::type_name::<String>();
  }
  any::type_name::<Box<dyn Any + Send>>()
}
