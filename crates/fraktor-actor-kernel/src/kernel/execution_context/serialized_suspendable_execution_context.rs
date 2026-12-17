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
use alloc::string::String;
use core::any::{self, Any};
use core::fmt;
use core::num::NonZeroUsize;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::PanicPayload;
use portable_atomic::{AtomicU8, Ordering};

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

type Task = Box<dyn FnOnce() + Send>;

const OFF: u8 = 0;
const ON: u8 = 1;
const SUSPENDED: u8 = 2;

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
  tasks: LockCell<VecDeque<Task>>,
}

/// Clears `On` when a sweep ends, also when a task unwinds out of it on a
/// host that cannot catch a panic, and submits the sweep again for the tasks
/// left.
struct SweepEnd<'a>(&'a Arc<Inner>);

impl Drop for SweepEnd<'_> {
  fn drop(&mut self) {
    self.0.remove_state(ON);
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
    let tasks =
      LockCell::new(SpinLockFactory.new_lock(), "SerializedSuspendableExecutionContext::tasks", VecDeque::new());
    Self { inner: Arc::new(Inner { throughput, context, state: AtomicU8::new(OFF), tasks }) }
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
  pub fn resume(&self) {
    self.inner.remove_state(SUSPENDED);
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
  fn remove_state(self: &Arc<Self>, state: u8) {
    self.state.fetch_and(!state, Ordering::AcqRel);
    self.attach();
  }

  fn attach(self: &Arc<Self>) {
    let waiting = !self.tasks.with(|tasks| tasks.is_empty());
    if waiting && self.state.compare_exchange(OFF, ON, Ordering::AcqRel, Ordering::Acquire).is_ok() {
      let inner = self.clone();
      self.context.execute(Box::new(move || inner.sweep()));
    }
  }

  fn sweep(self: &Arc<Self>) {
    let _end = SweepEnd(self);
    for _ in 0..self.throughput.get() {
      if self.state.load(Ordering::Acquire) != ON {
        return;
      }
      let Some(task) = self.tasks.with(VecDeque::pop_front) else {
        return;
      };
      if let Err(payload) = catch_unwind(task) {
        self.report_panic(payload);
      }
    }
  }

  fn report_panic(&self, payload: PanicPayload) {
    let message = payload
      .downcast_ref::<&'static str>()
      .map(|text| String::from(*text))
      .or_else(|| payload.downcast_ref::<String>().cloned());
    ignore_unwind(|| {
      self.context.report_failure_with_cause(message.as_deref(), any::type_name::<PanicPayload>(), Some(payload));
    });
  }
}

impl TaskExecutor for SerializedSuspendableExecutionContext {
  fn execute(&self, task: Task) {
    self.inner.tasks.with(|tasks| tasks.push_back(task));
    self.inner.attach();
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
