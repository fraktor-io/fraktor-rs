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

//! The materialized termination result of [`WatchTerminationFlow`](super::WatchTerminationFlow)
//! (`Future[Done]`, `GraphStages.scala:140-141`).

use alloc::vec::Vec;
use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

struct WatchSlot {
  outcome: Option<Result<(), StreamError>>,
  wakers: DropOneByOne<Vec<Waker>>,
}

/// Resolves to `Ok(())` when the watched stream completes or is cancelled normally, and to the
/// failure otherwise. Every clone observes the same result.
pub struct WatchTerminationFuture {
  slot: Arc<LockCell<WatchSlot>>,
}

impl Clone for WatchTerminationFuture {
  fn clone(&self) -> Self {
    Self { slot: self.slot.clone() }
  }
}

impl WatchTerminationFuture {
  pub(super) fn new() -> Self {
    Self { slot: Arc::new(LockCell::new(WatchSlot { outcome: None, wakers: DropOneByOne::default() })) }
  }

  /// Stores `result` unless a result is already stored, then wakes the waiting tasks after the
  /// lock is released (`Promise.trySuccess` / `Promise.tryFailure`).
  pub(super) fn complete(&self, result: Result<(), StreamError>) {
    let mut fresh = Some(result);
    let wakers = self.slot.with(|slot| {
      if slot.outcome.is_some() {
        return DropOneByOne::default();
      }
      slot.outcome = fresh.take();
      mem::take(&mut slot.wakers)
    });
    drop(fresh);
    for waker in wakers {
      StreamError::run_cleanup(move || waker.wake());
    }
  }

  /// Returns the result once the stream has terminated (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<(), StreamError>> {
    self.slot.with(|slot| slot.outcome.clone())
  }
}

impl Future for WatchTerminationFuture {
  type Output = Result<(), StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let ready = self.slot.with(|slot| match &slot.outcome {
      | Some(outcome) => Poll::Ready(outcome.clone()),
      | None => {
        if let Some(waker) = fresh.take_if(|waker| !slot.wakers.iter().any(|known| known.will_wake(waker))) {
          slot.wakers.push(waker);
        }
        Poll::Pending
      },
    });
    drop(fresh);
    ready
  }
}
