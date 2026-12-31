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

//! A context that runs the tasks given to it one at a time on another
//! context, and that can be suspended and resumed.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use core::any::Any;
use core::fmt;
use core::num::NonZeroUsize;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::ExecutionFailure;
use portable_atomic::{AtomicU8, Ordering};

use super::{Detour, SubmitFailure};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::collections::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

#[cfg(test)]
#[path = "serialized_suspendable_execution_context_test.rs"]
mod tests;

type Task = Box<dyn FnOnce() + Send>;

const OFF: u8 = 0;
const ON: u8 = 1;
const SUSPENDED: u8 = 2;

const IDLE: u8 = 0;
const HANDING: u8 = 1;
const DEFERRED: u8 = 2;

/// Runs the tasks given to it in the order given, one at a time, on an
/// underlying [`TaskExecutor`], and stops taking them while suspended.
///
/// Mirrors Pekko's `SerializedSuspendableExecutionContext`. A sweep on the
/// underlying context runs at most `throughput` tasks before it hands the
/// thread back and submits itself again for the tasks left. A sweep checks,
/// before each task, that the context is not suspended, so a task that
/// suspends the context is the last one of its sweep, unless a
/// [`resume`](Self::resume) lands before that check, as in Pekko. A panic in a task is
/// reported to the underlying context and the sweep goes on, as Pekko
/// reports a `NonFatal` throwable.
///
/// Pekko's factory unwraps a context of this type given as the underlying
/// one; [`new`](Self::new) cannot, so pass [`context`](Self::context) of the
/// outer one instead (`docs/pekko-differences/69-nested-serialized-context.yaml`).
///
/// A submitted sweep holds the shared state until it runs, as Pekko's
/// `context.execute(this)` does; the state never holds the sweep, so no
/// reference cycle forms.
#[derive(Clone)]
pub struct SerializedSuspendableExecutionContext {
  inner: Arc<Inner>,
}

struct Inner {
  throughput: NonZeroUsize,
  context: Arc<dyn TaskExecutor>,
  state: AtomicU8,
  // Whether a sweep is being handed to the context (`HANDING`), and whether a
  // sweep that ended inside that hand-over left the next submission to it
  // (`DEFERRED`).
  handing: AtomicU8,
  tasks: LockCell<DropOneByOne<VecDeque<Task>>>,
}

/// Clears `On` when a sweep ends, also when a task unwinds out of it on a
/// host that cannot catch a panic, and submits the sweep again for the tasks
/// left. A sweep that ends while it is still being handed over, as on a
/// context that runs a task inside `execute`, leaves that submission to the
/// hand-over, so such a context runs one sweep after another instead of one
/// inside another.
struct SweepEnd<'a>(&'a Arc<Inner>);

impl Drop for SweepEnd<'_> {
  fn drop(&mut self) {
    let inner = self.0;
    inner.state.fetch_and(!ON, Ordering::AcqRel);
    if inner.handing.compare_exchange(HANDING, DEFERRED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      Inner::attach_from_sweep(inner);
    }
  }
}

/// Ends a hand-over that unwinds out of the context's `execute`, and makes
/// the submission a sweep left to it.
struct HandOver<'a> {
  inner: &'a Arc<Inner>,
  returned: bool,
}

impl Drop for HandOver<'_> {
  fn drop(&mut self) {
    if !self.returned && self.inner.handing.swap(IDLE, Ordering::AcqRel) == DEFERRED {
      Inner::attach_from_sweep(self.inner);
    }
  }
}

impl SerializedSuspendableExecutionContext {
  /// Wraps `context`, running at most `throughput` tasks per sweep.
  ///
  /// `context` is used as given. To serialize on the same underlying context
  /// as another `SerializedSuspendableExecutionContext`, as Pekko's factory
  /// does when given one, pass `other.context()` rather than `other` itself;
  /// wrapping `other` would run each sweep as a task of its sweeps.
  #[must_use]
  pub fn new(throughput: NonZeroUsize, context: Arc<dyn TaskExecutor>) -> Self {
    let tasks = LockCell::new(
      SpinLockFactory.new_lock(),
      "SerializedSuspendableExecutionContext::tasks",
      DropOneByOne::default(),
    );
    Self {
      inner: Arc::new(Inner { throughput, context, state: AtomicU8::new(OFF), handing: AtomicU8::new(IDLE), tasks }),
    }
  }

  /// Returns the underlying context the tasks run on.
  #[must_use]
  pub fn context(&self) -> Arc<dyn TaskExecutor> {
    self.inner.context.clone()
  }

  /// Suspends running the tasks until [`resume`](Self::resume). Calling it
  /// again changes nothing.
  pub fn suspend(&self) {
    self.inner.state.fetch_or(SUSPENDED, Ordering::AcqRel);
  }

  /// Resumes running the tasks. Calling it when not suspended changes
  /// nothing.
  ///
  /// # Errors
  ///
  /// Returns the failure of the underlying context when it does not take the sweep, as
  /// `resume` throws it in Pekko (`SerializedSuspendableExecutionContext.scala:79-94`).
  pub fn resume(&self) -> Result<(), ExecutionFailure> {
    self.inner.state.fetch_and(!SUSPENDED, Ordering::AcqRel);
    Inner::attach(&self.inner)
  }

  /// Returns the number of tasks waiting to run.
  #[must_use]
  pub fn size(&self) -> usize {
    self.inner.tasks.with(|tasks| tasks.len())
  }

  /// Returns whether no task waits to run.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.tasks.with(|tasks| tasks.is_empty())
  }
}

impl Inner {
  /// Submits a sweep when tasks wait and none is submitted. Returns the first failure of
  /// the context, whose sweep then never ran: the state stays `On`, as in Pekko, where the
  /// throw leaves `attach` after the state has changed.
  fn attach(this: &Arc<Self>) -> Result<(), ExecutionFailure> {
    let mut result = Ok(());
    loop {
      let waiting = !this.tasks.with(|tasks| tasks.is_empty());
      if !waiting || this.state.compare_exchange(OFF, ON, Ordering::AcqRel, Ordering::Acquire).is_err() {
        return result;
      }
      this.handing.store(HANDING, Ordering::Release);
      let mut hand_over = HandOver { inner: this, returned: false };
      let inner = Arc::clone(this);
      let handed_over = this.context.execute(Box::new(move || Self::sweep(&inner)));
      hand_over.returned = true;
      let is_deferred = this.handing.swap(IDLE, Ordering::AcqRel) == DEFERRED;
      match handed_over {
        | Err(failure) if result.is_err() => this.report_sweep_failure(failure),
        | Err(failure) => result = Err(failure),
        | Ok(()) => {},
      }
      if !is_deferred {
        return result;
      }
    }
  }

  /// Submits the next sweep from the end of one. No caller is left to take a failure: in
  /// Pekko it leaves `run`, and the context logs it as the failure of a task
  /// (`AbstractDispatcher.scala:55-64`).
  fn attach_from_sweep(this: &Arc<Self>) {
    if let Err(failure) = Self::attach(this) {
      this.report_sweep_failure(failure);
    }
  }

  fn report_sweep_failure(&self, failure: ExecutionFailure) {
    let (message, cause_type, cause) = SubmitFailure::Refused(failure).into_parts();
    ignore_unwind(|| self.context.report_task_failure(message.as_deref(), cause_type, Some(cause)));
  }

  fn sweep(this: &Arc<Self>) {
    let _end = SweepEnd(this);
    for _ in 0..this.throughput.get() {
      if this.state.load(Ordering::Acquire) != ON {
        return;
      }
      let Some(task) = this.tasks.with(|tasks| tasks.pop_front()) else {
        return;
      };
      if let Err(payload) = catch_unwind(task) {
        SubmitFailure::Unwound(payload).report_to(&this.context);
      }
    }
  }
}

impl TaskExecutor for SerializedSuspendableExecutionContext {
  /// Queues `task`, and submits a sweep when none is submitted.
  ///
  /// # Errors
  ///
  /// Returns the failure of the underlying context when it does not take the sweep. The
  /// `task` stays queued, and a refusal hands back the sweep that would run it.
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.inner.tasks.with(|tasks| tasks.push_back(task));
    Inner::attach(&self.inner)
  }

  fn report_failure(&self, message: Option<&str>) {
    self.inner.context.report_failure(message);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    self.inner.context.report_failure_with_cause(message, cause_type, cause);
  }

  fn detour(&self) -> Option<&Detour> {
    self.inner.context.detour()
  }
}

/// Shows the state as Pekko's `toString` does: `Off`, `On`,
/// `Off & Suspended` or `On & Suspended`.
impl fmt::Display for SerializedSuspendableExecutionContext {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let text = match self.inner.state.load(Ordering::Acquire) {
      | OFF => "Off",
      | ON => "On",
      | SUSPENDED => "Off & Suspended",
      | _ => "On & Suspended",
    };
    f.write_str(text)
  }
}
