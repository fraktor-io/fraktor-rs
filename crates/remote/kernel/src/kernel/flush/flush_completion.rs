// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The promise that the flush before a shutdown completes (`FlushOnShutdown.scala:43`).

use alloc::vec::Vec;
use core::{
  fmt,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::LockCell;

#[cfg(test)]
#[path = "flush_completion_test.rs"]
mod tests;

#[derive(Default)]
struct Slot {
  outcome: Option<Result<(), ActorError>>,
  wakers: Vec<Waker>,
}

/// The end of a flush, which the transport waits for before it goes on with its shutdown.
///
/// A clone observes the same flush. The first outcome counts, as with Pekko's `Promise`.
#[derive(Clone)]
pub struct FlushCompletion {
  slot: Arc<LockCell<Slot>>,
}

impl FlushCompletion {
  /// The completion of a flush that has not ended.
  #[must_use]
  pub fn new() -> Self {
    Self { slot: Arc::new(LockCell::new(SpinLockFactory.new_lock(), Slot::default())) }
  }

  /// How the flush ended, or `None` before.
  #[must_use]
  pub fn outcome(&self) -> Option<Result<(), ActorError>> {
    self.slot.with(|slot| slot.outcome.clone())
  }

  pub(super) fn complete(&self, outcome: Result<(), ActorError>) {
    let (refused, wakers) = self.slot.with(|slot| {
      if slot.outcome.is_some() {
        return (Some(outcome), Vec::new());
      }
      slot.outcome = Some(outcome);
      (None, mem::take(&mut slot.wakers))
    });
    drop(refused);
    wakers.into_iter().for_each(Waker::wake);
  }
}

impl Default for FlushCompletion {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for FlushCompletion {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("FlushCompletion").field("outcome", &self.outcome()).finish()
  }
}

impl Future for FlushCompletion {
  type Output = Result<(), ActorError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let waker = context.waker().clone();
    let (outcome, unused) = self.slot.with(|slot| {
      if slot.outcome.is_some() || slot.wakers.iter().any(|registered| registered.will_wake(&waker)) {
        return (slot.outcome.clone(), Some(waker));
      }
      slot.wakers.push(waker);
      (None, None)
    });
    drop(unused);
    outcome.map_or(Poll::Pending, Poll::Ready)
  }
}
