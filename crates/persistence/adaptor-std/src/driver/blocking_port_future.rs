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

//! Lazy blocking-I/O future that runs file storage work on a dispatcher of the actor system, or in place.

use std::{
  any::{self, Any},
  future::Future,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{actor::scheduler::TaskExecutor, catch_unwind, ignore_unwind, UserValue};
use fraktor_actor_port::{thread::NoThread, ExecutionFailure};

#[cfg(test)]
#[path = "blocking_port_future_test.rs"]
mod tests;

type Action<T> = Box<dyn FnOnce() -> T + Send + 'static>;
type FailureHandler<T> = Box<dyn FnOnce(String) -> T + Send + 'static>;

const DROPPED_BY_DISPATCHER: &str = "the dispatcher dropped the blocking I/O task without running it";

struct SlotState<T> {
  result: Option<T>,
  waker: Option<Waker>,
}

struct Slot<T> {
  state: Mutex<SlotState<T>>,
}

impl<T> Slot<T> {
  fn new(waker: Waker) -> Self {
    Self { state: Mutex::new(SlotState { result: None, waker: Some(waker) }) }
  }

  fn complete(&self, value: T) {
    let (waker, replaced) = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      let replaced = state.result.replace(value);
      let waker = state.waker.take();
      (waker, replaced)
    };
    drop(replaced);
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn poll_result(&self, waker: &Waker) -> Option<T> {
    let cloned = waker.clone();
    let (result, stale, unused) = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(value) = state.result.take() {
        (Some(value), state.waker.take(), Some(cloned))
      } else {
        let stale = state.waker.replace(cloned);
        (None, stale, None)
      }
    };
    drop(stale);
    drop(unused);
    result
  }
}

/// The action of a future, and what makes the output when the action fails. The panic of the drop of
/// either one goes no further, so that it neither ends the process nor costs the output.
struct Work<T> {
  action: UserValue<Action<T>>,
  on_failure: UserValue<FailureHandler<T>>,
}

impl<T> Work<T> {
  fn new(action: impl FnOnce() -> T + Send + 'static, on_failure: impl FnOnce(String) -> T + Send + 'static) -> Self {
    Self { action: UserValue::new(Box::new(action)), on_failure: UserValue::new(Box::new(on_failure)) }
  }

  /// Runs the action. Its panic fails the future, as an exception fails the `Future` of a Pekko plugin.
  fn run_caught(self) -> T {
    let Self { action, on_failure } = self;
    catch_unwind(action.into_inner()).unwrap_or_else(|payload| {
      let message = panic_message(&*payload);
      // The drop of what the user threw may panic too, and the future would never complete.
      ignore_unwind(|| drop(payload));
      on_failure.into_inner()(message)
    })
  }

  /// Returns the output of a future whose action nobody runs.
  fn fail(self, message: &str) -> T {
    self.on_failure.into_inner()(message.to_owned())
  }
}

/// The work of one future on its way through the dispatcher. A dispatcher that cannot run it drops
/// it, which completes the future with a failure, as `Future(...)` fails when its dispatcher refuses it
/// (`Dispatcher.scala:103-118`).
struct Job<T> {
  work: Option<Work<T>>,
  slot: Arc<Slot<T>>,
}

impl<T> Job<T> {
  fn run(mut self) {
    if let Some(work) = self.work.take() {
      self.slot.complete(work.run_caught());
    }
  }
}

impl<T> Drop for Job<T> {
  fn drop(&mut self) {
    if let Some(work) = self.work.take() {
      self.slot.complete(work.fail(DROPPED_BY_DISPATCHER));
    }
  }
}

enum FuturePhase<T> {
  Idle { executor: Arc<dyn TaskExecutor>, work: Work<T> },
  InPlace(Work<T>),
  InFlight(Arc<Slot<T>>),
  Completed,
}

/// Lazy [`Future`] returned by built-in file-based persistence plugins.
///
/// Constructing the future performs no disk I/O. Its first poll hands the work to the dispatcher that
/// the plugin runs its file work on, as `Future(...)(streamDispatcher)` does in Pekko
/// (`LocalSnapshotStore.scala:64-72`). A write or a delete of
/// [`FileJournal`](crate::storage::FileJournal) runs in the first poll itself, on the thread of the journal
/// actor, as in `LeveldbStore.scala:86-151`. Polling after completion panics.
pub struct BlockingPortFuture<T> {
  phase: FuturePhase<T>,
}

impl<T: Send + 'static> BlockingPortFuture<T> {
  pub(crate) fn new(
    executor: Arc<dyn TaskExecutor>,
    action: impl FnOnce() -> T + Send + 'static,
    on_failure: impl FnOnce(String) -> T + Send + 'static,
  ) -> Self {
    Self { phase: FuturePhase::Idle { executor, work: Work::new(action, on_failure) } }
  }

  /// Runs `action` in the first poll, on the polling thread, which returns its result.
  pub(crate) fn in_place(
    action: impl FnOnce() -> T + Send + 'static,
    on_failure: impl FnOnce(String) -> T + Send + 'static,
  ) -> Self {
    Self { phase: FuturePhase::InPlace(Work::new(action, on_failure)) }
  }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  if let Some(msg) = payload.downcast_ref::<&str>() {
    (*msg).to_owned()
  } else if let Some(msg) = payload.downcast_ref::<String>() {
    msg.clone()
  } else {
    "blocking I/O task panicked".to_owned()
  }
}

impl<T: Send + 'static> Future for BlockingPortFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match mem::replace(&mut this.phase, FuturePhase::Completed) {
      | FuturePhase::Idle { executor, work } => {
        let slot = Arc::new(Slot::new(cx.waker().clone()));
        this.phase = FuturePhase::InFlight(Arc::clone(&slot));
        let job = Job { work: Some(work), slot };
        // An execution context that the user gives may panic. The panic drops the job, which fails the
        // future, and goes no further, as `Future(...)` fails when `execute` throws.
        ignore_unwind(|| match executor.execute(Box::new(move || job.run())) {
          | Ok(()) => {},
          // A dispatcher of the system has logged the refusal. The drop of the job fails the future.
          | Err(ExecutionFailure::Rejected(refused)) => drop(refused),
          // The dispatcher keeps the job and has logged nothing. The future waits for a later thread.
          | Err(ExecutionFailure::NoThread(refused)) => {
            let message = refused.to_string();
            executor.report_failure_with_cause(Some(&message), any::type_name::<NoThread>(), Some(Box::new(refused)));
          },
        });
        Poll::Pending
      },
      | FuturePhase::InPlace(work) => Poll::Ready(work.run_caught()),
      | FuturePhase::InFlight(slot) => {
        let output = slot.poll_result(cx.waker());
        if output.is_none() {
          this.phase = FuturePhase::InFlight(slot);
        }
        output.map_or(Poll::Pending, Poll::Ready)
      },
      | FuturePhase::Completed => panic!("BlockingPortFuture polled after completion"),
    }
  }
}
