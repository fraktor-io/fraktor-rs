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

//! Runs a context on an underlying context that runs each task inside
//! `execute`, and on one that records the reported panics.

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  any::{self, Any},
  num::NonZeroUsize,
  sync::atomic::{AtomicUsize, Ordering},
};
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};
use std::{panic::panic_any, sync::Mutex};

use super::SerializedSuspendableExecutionContext;
use crate::kernel::{actor::scheduler::TaskExecutor, sync::Arc};

/// Runs each task inside `execute`, recording how deep the calls nest.
#[derive(Default)]
struct InlineContext {
  depth: AtomicUsize,
  deepest: AtomicUsize,
  submissions: AtomicUsize,
  causes: Mutex<Vec<(Option<String>, &'static str)>>,
}

impl TaskExecutor for InlineContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
    self.deepest.fetch_max(depth, Ordering::SeqCst);
    task();
    self.depth.fetch_sub(1, Ordering::SeqCst);
    Ok(())
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    self.causes.lock().expect("causes lock").push((message.map(String::from), cause_type));
  }
}

fn serialized(throughput: usize, context: &Arc<InlineContext>) -> SerializedSuspendableExecutionContext {
  let throughput = NonZeroUsize::new(throughput).expect("a positive throughput");
  SerializedSuspendableExecutionContext::new(throughput, context.clone())
}

#[test]
fn an_inline_context_runs_sweeps_one_after_another() {
  let context = Arc::new(InlineContext::default());
  let sec = serialized(1, &context);
  let ran = Arc::new(AtomicUsize::new(0));
  sec.suspend();
  for _ in 0..1000 {
    let ran = ran.clone();
    sec
      .execute(Box::new(move || {
        ran.fetch_add(1, Ordering::SeqCst);
      }))
      .expect("the executor takes the task");
  }
  sec.resume().expect("the executor takes the task");
  assert_eq!(ran.load(Ordering::SeqCst), 1000);
  assert!(sec.is_empty());
  assert_eq!(context.submissions.load(Ordering::SeqCst), 1000, "one submission per sweep of one task");
  assert_eq!(context.deepest.load(Ordering::SeqCst), 1, "no sweep runs inside another");
}

#[test]
fn a_panic_is_reported_under_the_type_of_its_payload() {
  let context = Arc::new(InlineContext::default());
  let sec = serialized(3, &context);
  sec.suspend();
  sec.execute(Box::new(|| panic!("text"))).expect("the executor takes the task");
  sec.execute(Box::new(|| panic!("{}", String::from("formatted")))).expect("the executor takes the task");
  sec.execute(Box::new(|| panic_any(7_u32))).expect("the executor takes the task");
  sec.resume().expect("the executor takes the task");
  let causes = context.causes.lock().expect("causes lock").clone();
  assert_eq!(
    causes,
    [
      (Some(String::from("text")), any::type_name::<&str>()),
      (Some(String::from("formatted")), any::type_name::<String>()),
      (None, any::type_name::<Box<dyn Any + Send>>()),
    ]
  );
  assert_eq!(context.submissions.load(Ordering::SeqCst), 1, "the sweep goes on after each panic");
}

/// Refuses the first sweeps it gets, and keeps the others.
#[derive(Default)]
struct RefusesFirst {
  refusals: AtomicUsize,
  sweeps: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
  task_failures: Mutex<Vec<Option<String>>>,
}

impl TaskExecutor for RefusesFirst {
  fn execute(&self, sweep: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.refusals.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(Runnable::from_boxed(sweep)).into());
    }
    self.sweeps.lock().expect("sweeps lock").push(sweep);
    Ok(())
  }

  fn report_task_failure(&self, message: Option<&str>, _cause_type: &'static str, _cause: Option<Box<dyn Any + Send>>) {
    self.task_failures.lock().expect("failures lock").push(message.map(String::from));
  }
}

/// `SerializedSuspendableExecutionContext.scala:93-96`: the throw of the context leaves
/// `attach` after the state is `On`, and with it `execute` or `resume`.
#[test]
fn a_refused_sweep_is_the_error_of_the_call_that_submits_it() {
  for by_resume in [false, true] {
    let context = Arc::new(RefusesFirst { refusals: AtomicUsize::new(1), ..RefusesFirst::default() });
    let sec = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, context.clone());
    let ran = Arc::new(AtomicUsize::new(0));
    let count = ran.clone();
    let task = Box::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    });
    let refused = if by_resume {
      sec.suspend();
      sec.execute(task).expect("a suspended context submits nothing");
      sec.resume()
    } else {
      sec.execute(task)
    };
    let Err(ExecutionFailure::Rejected(refused)) = refused else { panic!("the refusal reaches the caller") };
    assert_eq!((sec.to_string().as_str(), sec.size()), ("On", 1), "the task stays queued");
    assert!(context.task_failures.lock().expect("failures lock").is_empty());

    refused.into_task().run();
    assert_eq!((ran.load(Ordering::SeqCst), sec.to_string().as_str()), (1, "Off"));
  }
}

/// The throw of `attach` at the end of `run` goes to the context that runs the sweep, which
/// logs it as the failure of a task (`AbstractDispatcher.scala:55-64`).
#[test]
fn a_sweep_refused_at_the_end_of_another_one_is_reported_as_a_task_failure() {
  let context = Arc::new(RefusesFirst::default());
  let sec = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, context.clone());
  for _ in 0..2 {
    sec.execute(Box::new(|| {})).expect("the context takes the sweep");
  }
  let sweep = context.sweeps.lock().expect("sweeps lock").pop().expect("a sweep");
  context.refusals.store(1, Ordering::SeqCst);
  sweep();
  let failures = context.task_failures.lock().expect("failures lock").clone();
  assert_eq!(failures, [Some(String::from("the executor refused the task"))]);
  assert_eq!(sec.size(), 1);
}

/// Runs its first sweep inside `execute`, and refuses the ones after it.
#[derive(Default)]
struct InlineThenRefusing {
  submissions: AtomicUsize,
}

impl TaskExecutor for InlineThenRefusing {
  fn execute(&self, sweep: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.submissions.fetch_add(1, Ordering::SeqCst) > 0 {
      return Err(RejectedExecution::new(Runnable::from_boxed(sweep)).into());
    }
    sweep();
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    panic!("the caller has the failure");
  }
}

/// The throw at the end of `run` passes through a context that runs its tasks in place, and
/// so reaches the caller whose `attach` submitted the first sweep.
#[test]
fn a_sweep_refused_behind_one_that_ran_in_place_is_the_error_of_the_call() {
  let context = Arc::new(InlineThenRefusing::default());
  let sec = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, context.clone());
  sec.suspend();
  for _ in 0..2 {
    sec.execute(Box::new(|| {})).expect("a suspended context submits nothing");
  }
  assert!(matches!(sec.resume(), Err(ExecutionFailure::Rejected(_))));
  assert_eq!((sec.to_string().as_str(), sec.size()), ("On", 1), "the second task stays queued");
  assert_eq!(context.submissions.load(Ordering::SeqCst), 2);
}
