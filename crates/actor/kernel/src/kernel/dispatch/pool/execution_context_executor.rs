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

//! The executor of a dispatcher that runs on an execution context.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

use super::Refusal;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_context::SubmitFailure;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind, resume_panic};
use crate::kernel::sync::{Arc, LockCell, OwnerRecord};

#[cfg(test)]
#[path = "execution_context_executor_test.rs"]
mod tests;

/// Runs the mailboxes of a dispatcher on the execution context a
/// `BootstrapSetup` gives, as Pekko's `DefaultExecutorServiceConfigurator`
/// wraps `defaultExecutionContext`. It refuses a task when the context does, as the
/// exception of `ec.execute(command)` leaves it, and its shutdown leaves the context to
/// its owner.
///
/// Every caller hands its tasks to the context itself, as
/// `ec.execute(command)` does (`AbstractDispatcher.scala:618`). No caller
/// leaves a task to another one, which may be blocked in the task it runs.
///
/// A context may run a task on the caller's thread before `execute`
/// returns. A mailbox run that hands its next run over from inside, as a run
/// with messages left does, would then nest one call deeper per run. The
/// tasks of one caller are therefore handed to the context one after another
/// from its outermost call: a task it submits while it hands another over
/// waits in the caller's own list, as in the thread-local batch of Pekko's
/// `BatchingExecutor` (`BatchingExecutor.scala:67-75, 138-148`).
#[derive(Clone)]
pub(crate) struct ExecutionContextExecutor {
  context: Arc<dyn TaskExecutor>,
  handing: Arc<Handing>,
}

/// A caller, and the tasks that wait for its outermost call.
type Caller = (Option<usize>, DropOneByOne<VecDeque<Runnable>>);

/// The callers that hand a task over now, each with the tasks it submitted
/// meanwhile.
///
/// A caller is an execution context as the host names it. It is listed only
/// while its outermost `execute` is on its stack, so nothing stays behind for
/// a thread that ended. On a host that cannot tell contexts apart, all of them
/// are the one caller `None`.
struct Handing {
  callers: LockCell<Vec<Caller>>,
}

impl Handing {
  fn new(locks: &dyn LockFactory) -> Self {
    Self { callers: LockCell::new(locks.new_lock(), "ExecutionContextExecutor::callers", Vec::new()) }
  }

  /// Lists `caller` and returns `task` for it to hand over. A caller that is
  /// listed gets nothing: its task waits for its outermost call.
  fn enter(&self, caller: Option<usize>, task: Runnable) -> Option<Runnable> {
    self.callers.with(|callers| match callers.iter_mut().find(|(listed, _)| *listed == caller) {
      | Some((_, waiting)) => {
        waiting.push_back(task);
        None
      },
      | None => {
        callers.push((caller, DropOneByOne(VecDeque::new())));
        Some(task)
      },
    })
  }

  /// Returns the task that waits longest for `caller`. When none waits, the
  /// caller is no longer listed.
  fn next(&self, caller: Option<usize>) -> Option<Runnable> {
    self.callers.with(|callers| {
      let index = callers.iter().position(|(listed, _)| *listed == caller)?;
      let next = callers[index].1.pop_front();
      if next.is_none() {
        callers.swap_remove(index);
      }
      next
    })
  }

  fn lists(&self, caller: Option<usize>) -> bool {
    self.callers.with(|callers| callers.iter().any(|(listed, _)| *listed == caller))
  }
}

/// On an unwind out of the outermost call of `caller`, hands over what waits
/// for it, and so takes it off the list: a batch that fails submits what is
/// left of it again, and the throw goes on (`BatchingExecutor.scala:77-84,
/// 91-95`). Only a host that catches nothing lets a panic of the context get
/// that far.
///
/// The panic is on its way then, so one of a report ends here: a second one would abort.
///
/// A mailbox submits no other run while one waits here. A run that was dropped,
/// or kept for a later call, would leave its actor without one.
struct ListedGuard<'a> {
  executor: &'a ExecutionContextExecutor,
  caller: Option<usize>,
  armed: bool,
}

impl Drop for ListedGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    while let Some(task) = self.executor.handing.next(self.caller) {
      ignore_unwind(|| self.executor.hand_over_waiting(task));
    }
  }
}

impl ExecutionContextExecutor {
  pub(crate) fn new(context: Arc<dyn TaskExecutor>, locks: &dyn LockFactory) -> Self {
    Self { context, handing: Arc::new(Handing::new(locks)) }
  }

  /// Returns whether the current execution context is actively inside this
  /// executor's outer `execute` handing loop (including synchronous nested
  /// executions on `InlineTaskExecutor`, #1229).
  pub(crate) fn is_handing_on_current_context(&self) -> bool {
    self.handing.lists(OwnerRecord::caller())
  }

  fn hand_over(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.context.execute(Box::new(move || task.run()))
  }

  /// Hands over a task that waited, and once more when the context refuses it, as the
  /// dispatcher would do (`Dispatcher.scala:146-171`). The call that submitted the task
  /// has returned, so the context reports a failure and the task is dropped.
  ///
  /// # Panics
  ///
  /// Panics when the report does, like the context when a task leaves it.
  fn hand_over_waiting(&self, task: Runnable) {
    let handed_over = match self.hand_over(task) {
      | Err(ExecutionFailure::Rejected(refused)) => {
        let (task, _first) = Refusal::split(refused);
        self.hand_over(task)
      },
      | other => other,
    };
    if let Err(failure) = handed_over {
      SubmitFailure::Refused(failure).report_to(&self.context);
    }
  }
}

impl DispatcherExecutor for ExecutionContextExecutor {
  /// Hands `task` to the context, and then what this caller submitted
  /// meanwhile.
  ///
  /// # Errors
  ///
  /// Returns the failure of the context for `task`. It reports one for a task that was
  /// submitted meanwhile.
  ///
  /// # Panics
  ///
  /// Raises the first panic that leaves the context once the tasks behind it
  /// are handed over too, as a batch submits what is left of it again and then
  /// throws (`BatchingExecutor.scala:77-84, 91-95`). Only this caller would
  /// ever hand them over. On a host that catches nothing they are handed over
  /// while the first panic unwinds. Rust aborts the process when a second one
  /// leaves the context meanwhile.
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let caller = OwnerRecord::caller();
    let Some(task) = self.handing.enter(caller, task) else {
      return Ok(());
    };
    let mut guard = ListedGuard { executor: self, caller, armed: true };
    let mut handed_over = catch_unwind(|| self.hand_over(task));
    while let Some(waiting) = self.handing.next(caller) {
      match catch_unwind(|| self.hand_over_waiting(waiting)) {
        | Err(payload) if handed_over.is_ok() => handed_over = Err(payload),
        | Err(payload) => ignore_unwind(|| drop(payload)),
        | Ok(()) => {},
      }
    }
    guard.armed = false;
    drop(guard);
    match handed_over {
      | Ok(taken) => taken,
      | Err(payload) => resume_panic(payload),
    }
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for ExecutionContextExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  /// The system registers this executor only for the default dispatcher,
  /// which cannot be pinned, so no pinned actor runs on it.
  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}
