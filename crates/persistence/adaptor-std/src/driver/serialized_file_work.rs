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

//! Runs the file work of a store one task at a time, in order, on a dispatcher.

use std::{any::Any, cell::Cell, num::NonZeroUsize, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::TaskExecutor, execution_context::SerializedSuspendableExecutionContext, ignore_unwind,
};
use fraktor_actor_port::ExecutionFailure;

type Task = Box<dyn FnOnce() + Send>;

thread_local! {
  /// Whether the innermost sweep on this thread runs only to drop its tasks.
  static SWEEP_REFUSED: Cell<bool> = const { Cell::new(false) };
}

/// A [`SerializedSuspendableExecutionContext`] that drops the tasks of a sweep that its dispatcher
/// refuses, or panics on.
///
/// The context alone would keep them, and every later task, forever: it stays `On` for a sweep that
/// never runs (`SerializedSuspendableExecutionContext.scala:93`). A store needs them dropped, because
/// Pekko gives each file operation to its dispatcher as a `Future` of its own, and one that the
/// dispatcher refuses fails (`LocalSnapshotStore.scala:64-72`, `Dispatcher.scala:103-118`).
pub(crate) struct SerializedFileWork(SerializedSuspendableExecutionContext);

impl SerializedFileWork {
  /// Serializes on `dispatcher`, and gives its thread back after each task.
  pub(crate) fn new(dispatcher: Arc<dyn TaskExecutor>) -> Self {
    Self(SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, Arc::new(SweepContext(dispatcher))))
  }
}

impl TaskExecutor for SerializedFileWork {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.0.execute(Box::new(move || {
      if SWEEP_REFUSED.get() {
        drop(task);
      } else {
        task();
      }
    }))
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.0.report_failure_with_cause(message, cause_type, cause);
  }
}

/// The dispatcher as the context sees it: a sweep always runs, if only to drop its tasks.
struct SweepContext(Arc<dyn TaskExecutor>);

impl TaskExecutor for SweepContext {
  fn execute(&self, sweep: Task) -> Result<(), ExecutionFailure> {
    let sweep = Sweep(Some(sweep));
    // A panic of the dispatcher drops the sweep as well. It ends here, because the context submits the
    // next sweep from a `drop`, where a second panic would abort the process.
    let mut taken = Ok(());
    ignore_unwind(|| {
      taken = match self.0.execute(Box::new(move || sweep.run())) {
        // The dispatcher has logged the refusal. The drop of the sweep runs it, which drops its tasks.
        | Err(ExecutionFailure::Rejected(refused)) => {
          drop(refused);
          Ok(())
        },
        | other => other,
      };
    });
    taken
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.0.report_failure_with_cause(message, cause_type, cause);
  }
}

/// Marks the innermost sweep of this thread as refused or accepted until it is dropped, also when the
/// sweep unwinds.
///
/// Sweeps nest: the end of a refused sweep submits the next one, and a dispatcher may accept that one
/// and run it on the calling thread.
struct SweepScope {
  outer: bool,
}

impl SweepScope {
  fn enter(refused: bool) -> Self {
    Self { outer: SWEEP_REFUSED.replace(refused) }
  }
}

impl Drop for SweepScope {
  fn drop(&mut self) {
    SWEEP_REFUSED.set(self.outer);
  }
}

struct Sweep(Option<Task>);

impl Sweep {
  fn run(mut self) {
    if let Some(sweep) = self.0.take() {
      let _scope = SweepScope::enter(false);
      sweep();
    }
  }
}

impl Drop for Sweep {
  /// Runs a refused sweep. A panic of the log handler leaves a sweep, and ends here: Pekko drops no
  /// sweep, and the panic of a dispatcher may be what drops this one, where a second one aborts. What
  /// the log handler panicked with is a value of the user, whose drop may panic as well.
  fn drop(&mut self) {
    if let Some(sweep) = self.0.take() {
      let _scope = SweepScope::enter(true);
      ignore_unwind(sweep);
    }
  }
}
