// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The completion of a coordinated shutdown run.

use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

use crate::kernel::sync::{Arc, LockCell};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "coordinated_shutdown_future_test.rs"]
mod tests;

/// The result of a coordinated shutdown run: success, or the failure that
/// ended it.
use core::mem;
pub(crate) type RunOutcome = Result<(), Arc<dyn Error + Send + Sync>>;

struct Slot {
  outcome: Option<RunOutcome>,
  wakers: Vec<Waker>,
}

/// The completion of a run of the coordinated shutdown.
///
/// Mirrors the `Future[Done]` that `CoordinatedShutdown.run` returns
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-777`):
/// every call of `run` returns a handle on the same completion, which holds
/// the first result. A failure is the error of a task in a phase that does
/// not recover, or a `TimeoutException` when such a phase times out.
#[derive(Clone)]
pub struct CoordinatedShutdownFuture {
  slot: Arc<LockCell<Slot>>,
}

impl CoordinatedShutdownFuture {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    let slot = Slot { outcome: None, wakers: Vec::new() };
    Self { slot: Arc::new(LockCell::new(locks.new_lock(), "CoordinatedShutdownFuture::slot", slot)) }
  }

  /// Returns whether the run has ended.
  pub fn is_completed(&self) -> bool {
    self.slot.with(|slot| slot.outcome.is_some())
  }

  /// Returns the result of the run once it has ended.
  pub fn result(&self) -> Option<RunOutcome> {
    self.slot.with(|slot| slot.outcome.clone())
  }

  /// Keeps `outcome` unless the run has already ended, and wakes the
  /// waiters after the lock is released. Returns whether `outcome` was kept.
  pub(crate) fn complete(&self, outcome: RunOutcome) -> bool {
    let (kept, wakers) = self.slot.with(|slot| {
      if slot.outcome.is_some() {
        (Some(outcome), Vec::new())
      } else {
        slot.outcome.get_or_insert(outcome);
        (None, mem::take(&mut slot.wakers))
      }
    });
    let completed = kept.is_none();
    drop(kept);
    for waker in wakers {
      waker.wake();
    }
    completed
  }
}

impl Future for CoordinatedShutdownFuture {
  type Output = RunOutcome;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let waker = context.waker().clone();
    let (polled, unused) = self.slot.with(|slot| {
      if let Some(outcome) = &slot.outcome {
        (Poll::Ready(outcome.clone()), Some(waker))
      } else if slot.wakers.iter().any(|registered| registered.will_wake(&waker)) {
        (Poll::Pending, Some(waker))
      } else {
        slot.wakers.push(waker);
        (Poll::Pending, None)
      }
    });
    drop(unused);
    polled
  }
}

impl fmt::Debug for CoordinatedShutdownFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("CoordinatedShutdownFuture").field("completed", &self.is_completed()).finish()
  }
}
