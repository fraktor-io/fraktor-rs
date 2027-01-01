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

//! What a caller learns from an executor that fails.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::{self, Any};

use fraktor_actor_port::{thread::NoThread, ExecutionFailure, RejectedExecution, Runnable};
use portable_atomic::{AtomicBool, Ordering};
use spin::Mutex;

use super::{submit, SubmitFailure};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{report_that_leaves, FailingReports, REPORT_OF_REFUSAL};

type Fails = fn(Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure>;

/// Fails as the test says, and records what it has to report.
struct Failing {
  fails: Fails,
  reports: Mutex<Vec<(Option<String>, &'static str, bool)>>,
}

impl TaskExecutor for Failing {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    (self.fails)(task)
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let typed = cause.is_some_and(|cause| cause.is::<RejectedExecution>() || cause.is::<NoThread>());
    self.reports.lock().push((message.map(ToString::to_string), cause_type, typed));
  }
}

const REJECTS: Fails = |task| Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
const LACKS_THREADS: Fails = |_| Err(NoThread::new("none is left".into()).into());
const PANICS: Fails = |_| panic!("the executor broke");

fn failure_of(fails: Fails) -> (Failing, SubmitFailure) {
  let executor = Failing { fails, reports: Mutex::default() };
  let failure = submit(&executor, Box::new(|| {})).expect_err("the executor fails");
  (executor, failure)
}

/// `ExecutionContext.reportFailure(t)` gets the exception itself.
#[test]
fn a_failure_is_reported_with_its_own_text_type_and_value() {
  let cases = [
    (REJECTS, "the executor refused the task", any::type_name::<RejectedExecution>(), true),
    (LACKS_THREADS, "unable to start a thread: none is left", any::type_name::<NoThread>(), true),
    (PANICS, "the executor broke", any::type_name::<&str>(), false),
  ];
  for (fails, text, cause_type, typed) in cases {
    let (executor, failure) = failure_of(fails);
    assert!(executor.reports.lock().is_empty(), "the caller decides who hears of it");
    failure.report_to(&executor);
    assert_eq!(executor.reports.lock().as_slice(), [(Some(String::from(text)), cause_type, typed)]);
  }
}

#[test]
fn a_failure_becomes_the_outcome_of_the_work() {
  let (_, refusal) = failure_of(REJECTS);
  assert_eq!(refusal.into_error().to_string(), "the executor refused the task");
}

#[test]
fn a_report_drops_the_refused_task_and_no_panic_of_the_drop_unwinds() {
  struct PanicsOnDrop(Arc<AtomicBool>);
  impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
      panic!("the drop broke");
    }
  }
  let dropped = Arc::new(AtomicBool::new(false));
  let held = PanicsOnDrop(Arc::clone(&dropped));
  let executor = Failing { fails: REJECTS, reports: Mutex::default() };

  let failure = submit(&executor, Box::new(move || drop(held))).expect_err("the executor refuses");
  assert!(!dropped.load(Ordering::Acquire), "the refusal holds the task");
  failure.report_to(&executor);

  assert!(dropped.load(Ordering::Acquire));
  assert_eq!(executor.reports.lock().len(), 1);
}

/// Nothing in `reportFailure` catches what the log handler throws (`AbstractDispatcher.scala:91-102,220-224`).
#[test]
fn a_panic_of_the_report_reaches_the_one_that_reports() {
  let executor = FailingReports::refusing();
  let refusal = submit(&executor, Box::new(|| {})).expect_err("the executor refuses");
  assert_eq!(report_that_leaves(|| refusal.report_to(&executor)), REPORT_OF_REFUSAL);
}
