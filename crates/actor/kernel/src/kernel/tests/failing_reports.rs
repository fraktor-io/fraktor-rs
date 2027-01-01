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

//! A context whose log handler panics.

extern crate std;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use std::panic::panic_any;
use std::sync::Mutex;

use fraktor_actor_port::{ExecutionFailure, PanicPayload, RejectedExecution, Runnable};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::catch_unwind;

/// A context that keeps its tasks for the test or runs them in place, and that can refuse
/// them. Each failure that it has to report makes it panic with `report of <failure>`, as a
/// log handler that throws does to `reportFailure` (`AbstractDispatcher.scala:91-102`).
#[derive(Default)]
pub(crate) struct FailingReports {
  in_place: bool,
  refuses: AtomicBool,
  tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
  submissions: AtomicUsize,
  fails_for_tasks: AtomicBool,
  task_failures: Mutex<Vec<Option<String>>>,
}

impl FailingReports {
  pub(crate) fn in_place() -> Self {
    Self { in_place: true, ..Self::default() }
  }

  pub(crate) fn refusing() -> Self {
    Self { refuses: AtomicBool::new(true), ..Self::default() }
  }

  pub(crate) fn refuse(&self) {
    self.refuses.store(true, Ordering::Release);
  }

  /// Makes the log handler panic for the failure of a whole task as well, which it only
  /// records otherwise.
  pub(crate) fn fail_for_tasks(&self) {
    self.fails_for_tasks.store(true, Ordering::Release);
  }

  /// Runs the task that waits longest, and returns what leaves it.
  pub(crate) fn run_next(&self) -> Result<(), PanicPayload> {
    let task = self.tasks.lock().unwrap().pop_front().expect("a task waits");
    catch_unwind(task)
  }

  pub(crate) fn submissions(&self) -> usize {
    self.submissions.load(Ordering::Acquire)
  }

  /// The failures of whole tasks, which this context can report.
  pub(crate) fn task_failures(&self) -> Vec<Option<String>> {
    self.task_failures.lock().unwrap().clone()
  }
}

impl TaskExecutor for FailingReports {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::AcqRel);
    if self.refuses.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    if self.in_place {
      task();
    } else {
      self.tasks.lock().unwrap().push_back(task);
    }
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    panic_any(format!("report of {}", message.unwrap_or("nothing")));
  }

  fn report_task_failure(&self, message: Option<&str>, _cause_type: &'static str, _cause: Option<Box<dyn Any + Send>>) {
    self.task_failures.lock().unwrap().push(message.map(String::from));
    if self.fails_for_tasks.load(Ordering::Acquire) {
      self.report_failure(message);
    }
  }
}

/// The text with which a [`FailingReports`] panics for a task that it refuses.
pub(crate) const REPORT_OF_REFUSAL: &str = "report of the executor refused the task";

/// Returns the text of the log handler, which `body` has to panic with.
pub(crate) fn report_that_leaves(body: impl FnOnce()) -> String {
  let left = catch_unwind(body).expect_err("the panic of the report leaves the call");
  *left.downcast::<String>().expect("the text of the log handler")
}
